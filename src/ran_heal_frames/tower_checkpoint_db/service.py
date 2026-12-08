"""SQLite WAL storage for RAN topology policy versions, sessions, leases, and orders."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Iterable

from .contracts import (
    DispatchOrderRecord,
    HealSessionCheckpoint,
    LeaseArbitrationDecision,
    LeaseCompletionAction,
    LeaseCompletionResult,
    MutexLeaseConflictError,
    NeMutexLease,
    OptimisticLockError,
    OrderNotFoundError,
    OrderStatus,
    QuarantineEntry,
    SessionNotFoundError,
    SessionState,
    TopologyDriftError,
    TopologyPolicyRecord,
    TopologyVersionNotFoundError,
    decode_json_dict,
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS topology_meta (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    active_version INTEGER NOT NULL,
    active_epoch INTEGER NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS topology_policies (
    version INTEGER PRIMARY KEY,
    cluster_id TEXT NOT NULL,
    description TEXT NOT NULL,
    allowed_nes_json TEXT NOT NULL,
    neighbors_json TEXT NOT NULL,
    allowed_commands_json TEXT NOT NULL,
    disruptive_commands_json TEXT NOT NULL,
    max_cluster_disruptive INTEGER NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS heal_sessions (
    session_id TEXT PRIMARY KEY,
    ne_id TEXT NOT NULL,
    locked_topology_version INTEGER NOT NULL,
    locked_policy_epoch INTEGER NOT NULL,
    state TEXT NOT NULL,
    byte_watermark INTEGER NOT NULL,
    frame_watermark INTEGER NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS dispatch_orders (
    order_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    session_id TEXT NOT NULL,
    ne_id TEXT NOT NULL,
    action_seq INTEGER NOT NULL,
    command TEXT NOT NULL,
    params_json TEXT NOT NULL,
    rollback_json TEXT,
    topology_version INTEGER NOT NULL,
    risk_level TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at REAL NOT NULL,
    is_disruptive INTEGER NOT NULL DEFAULT 0,
    lease_reused INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS ne_mutex_leases (
    ne_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    order_id TEXT NOT NULL,
    topology_version INTEGER NOT NULL,
    command TEXT NOT NULL,
    acquired_at REAL NOT NULL,
    expires_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS quarantine_records (
    entry_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    ne_id TEXT NOT NULL,
    topology_version INTEGER NOT NULL,
    fault_code TEXT NOT NULL,
    byte_offset INTEGER NOT NULL,
    raw_excerpt TEXT NOT NULL,
    detail TEXT NOT NULL,
    created_at REAL NOT NULL,
    entry_tick INTEGER NOT NULL DEFAULT 0,
    entry_seq INTEGER NOT NULL DEFAULT 0
);
"""

# Columns added after the initial snapshot; applied by _configure_wal so that a
# database created by an earlier version is upgraded in place.
DISPATCH_ORDER_MIGRATIONS: tuple[tuple[str, str], ...] = (
    ("is_disruptive", "INTEGER NOT NULL DEFAULT 0"),
    ("lease_reused", "INTEGER NOT NULL DEFAULT 0"),
)

QUARANTINE_MIGRATIONS: tuple[tuple[str, str], ...] = (
    ("entry_tick", "INTEGER NOT NULL DEFAULT 0"),
    ("entry_seq", "INTEGER NOT NULL DEFAULT 0"),
)


class TowerCheckpointStore:
    """Thread-safe SQLite WAL persistence layer with CAS version control."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self.db_path),
            timeout=10.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._configure_wal()

    def _configure_wal(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.executescript(SCHEMA_SQL)
            self._migrate_dispatch_orders_unlocked()

    def _migrate_dispatch_orders_unlocked(self) -> None:
        for table, migrations in (
            ("dispatch_orders", DISPATCH_ORDER_MIGRATIONS),
            ("quarantine_records", QUARANTINE_MIGRATIONS),
        ):
            existing = {
                str(row["name"])
                for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            for column, ddl in migrations:
                if column in existing:
                    continue
                self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _active_meta_unlocked(self) -> tuple[int, int]:
        row = self._conn.execute(
            "SELECT active_version, active_epoch FROM topology_meta WHERE singleton_id = 1"
        ).fetchone()
        if row is None:
            raise TopologyVersionNotFoundError("Topology metadata has not been initialized")
        return int(row["active_version"]), int(row["active_epoch"])

    def _row_to_topology(self, row: sqlite3.Row, active_version: int, active_epoch: int) -> TopologyPolicyRecord:
        raw_neighbors = json.loads(row["neighbors_json"])
        neighbors = {str(k): tuple(str(n) for n in v) for k, v in raw_neighbors.items()}
        version = int(row["version"])
        return TopologyPolicyRecord(
            version=version,
            policy_epoch=active_epoch if version == active_version else 0,
            cluster_id=str(row["cluster_id"]),
            description=str(row["description"]),
            allowed_nes=tuple(str(x) for x in json.loads(row["allowed_nes_json"])),
            neighbors=neighbors,
            allowed_commands=tuple(str(x) for x in json.loads(row["allowed_commands_json"])),
            disruptive_commands=tuple(str(x) for x in json.loads(row["disruptive_commands_json"])),
            max_cluster_disruptive=int(row["max_cluster_disruptive"]),
            created_at=float(row["created_at"]),
            is_active=(version == active_version),
        )

    def ensure_default_topology(self, default_spec: dict[str, Any]) -> TopologyPolicyRecord:
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT active_version, active_epoch FROM topology_meta WHERE singleton_id = 1"
                ).fetchone()
                if existing is not None:
                    row = self._conn.execute(
                        "SELECT * FROM topology_policies WHERE version = ?",
                        (int(existing["active_version"]),),
                    ).fetchone()
                    self._conn.execute("COMMIT")
                    return self._row_to_topology(
                        row, int(existing["active_version"]), int(existing["active_epoch"])
                    )
                version = int(default_spec.get("version", 1))
                neighbors_norm = self._symmetrize_neighbors(default_spec.get("neighbors", {}))
                self._conn.execute(
                    """
                    INSERT INTO topology_policies (
                        version, cluster_id, description, allowed_nes_json,
                        neighbors_json, allowed_commands_json, disruptive_commands_json,
                        max_cluster_disruptive, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        version,
                        str(default_spec.get("cluster_id", "ran-default")),
                        str(default_spec.get("description", "Initial RAN topology")),
                        json.dumps(list(default_spec.get("allowed_nes", [])), ensure_ascii=False),
                        json.dumps(neighbors_norm, ensure_ascii=False),
                        json.dumps(list(default_spec.get("allowed_commands", [])), ensure_ascii=False),
                        json.dumps(list(default_spec.get("disruptive_commands", [])), ensure_ascii=False),
                        int(default_spec.get("max_cluster_disruptive", 2)),
                        now,
                    ),
                )
                self._conn.execute(
                    """
                    INSERT INTO topology_meta (singleton_id, active_version, active_epoch, updated_at)
                    VALUES (1, ?, 1, ?)
                    """,
                    (version, now),
                )
                row = self._conn.execute(
                    "SELECT * FROM topology_policies WHERE version = ?", (version,)
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_topology(row, version, 1)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    @staticmethod
    def _symmetrize_neighbors(raw_neighbors: dict[str, Iterable[str]]) -> dict[str, list[str]]:
        graph: dict[str, set[str]] = {}
        for node, adj in raw_neighbors.items():
            src = str(node)
            graph.setdefault(src, set())
            for peer in adj:
                dst = str(peer)
                if dst == src:
                    continue
                graph[src].add(dst)
                graph.setdefault(dst, set()).add(src)
        return {k: sorted(v) for k, v in sorted(graph.items())}

    def get_active_topology(self) -> TopologyPolicyRecord:
        with self._lock:
            active_ver, active_epoch = self._active_meta_unlocked()
            row = self._conn.execute(
                "SELECT * FROM topology_policies WHERE version = ?", (active_ver,)
            ).fetchone()
            if row is None:
                raise TopologyVersionNotFoundError(f"Active topology version {active_ver} missing")
            return self._row_to_topology(row, active_ver, active_epoch)

    def get_topology(self, version: int) -> TopologyPolicyRecord:
        with self._lock:
            active_ver, active_epoch = self._active_meta_unlocked()
            row = self._conn.execute(
                "SELECT * FROM topology_policies WHERE version = ?", (int(version),)
            ).fetchone()
            if row is None:
                raise TopologyVersionNotFoundError(f"Topology version {version} not found")
            return self._row_to_topology(row, active_ver, active_epoch)

    def list_topologies(self) -> list[TopologyPolicyRecord]:
        with self._lock:
            active_ver, active_epoch = self._active_meta_unlocked()
            rows = self._conn.execute(
                "SELECT * FROM topology_policies ORDER BY version ASC"
            ).fetchall()
            return [self._row_to_topology(row, active_ver, active_epoch) for row in rows]

    def publish_topology(
        self,
        expected_version: int,
        cluster_id: str,
        description: str,
        allowed_nes: Iterable[str],
        neighbors: dict[str, Iterable[str]],
        allowed_commands: Iterable[str],
        disruptive_commands: Iterable[str],
        max_cluster_disruptive: int = 2,
    ) -> TopologyPolicyRecord:
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                active_ver, active_epoch = self._active_meta_unlocked()
                if active_ver != int(expected_version):
                    raise OptimisticLockError(
                        f"Expected active topology version {expected_version}, found {active_ver}"
                    )
                max_row = self._conn.execute(
                    "SELECT COALESCE(MAX(version), 0) AS mv FROM topology_policies"
                ).fetchone()
                new_version = int(max_row["mv"]) + 1
                new_epoch = active_epoch + 1
                neighbors_norm = self._symmetrize_neighbors(neighbors)
                self._conn.execute(
                    """
                    INSERT INTO topology_policies (
                        version, cluster_id, description, allowed_nes_json,
                        neighbors_json, allowed_commands_json, disruptive_commands_json,
                        max_cluster_disruptive, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        new_version,
                        cluster_id,
                        description,
                        json.dumps(sorted(set(str(x) for x in allowed_nes)), ensure_ascii=False),
                        json.dumps(neighbors_norm, ensure_ascii=False),
                        json.dumps(sorted(set(str(x) for x in allowed_commands)), ensure_ascii=False),
                        json.dumps(sorted(set(str(x) for x in disruptive_commands)), ensure_ascii=False),
                        int(max_cluster_disruptive),
                        now,
                    ),
                )
                self._conn.execute(
                    """
                    UPDATE topology_meta
                    SET active_version = ?, active_epoch = ?, updated_at = ?
                    WHERE singleton_id = 1
                    """,
                    (new_version, new_epoch, now),
                )
                self._conn.execute(
                    """
                    UPDATE heal_sessions
                    SET state = ?, updated_at = ?
                    WHERE state = ? AND locked_policy_epoch != ?
                    """,
                    (SessionState.INVALIDATED.value, now, SessionState.OPEN.value, new_epoch),
                )
                row = self._conn.execute(
                    "SELECT * FROM topology_policies WHERE version = ?", (new_version,)
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_topology(row, new_version, new_epoch)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def rollback_topology(self, expected_version: int, target_version: int) -> TopologyPolicyRecord:
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                active_ver, active_epoch = self._active_meta_unlocked()
                if active_ver != int(expected_version):
                    raise OptimisticLockError(
                        f"Rollback CAS mismatch: expected version {expected_version}, actual {active_ver}"
                    )
                target_row = self._conn.execute(
                    "SELECT * FROM topology_policies WHERE version = ?", (int(target_version),)
                ).fetchone()
                if target_row is None:
                    raise TopologyVersionNotFoundError(f"Target rollback version {target_version} missing")
                new_epoch = active_epoch + 1
                self._conn.execute(
                    """
                    UPDATE topology_meta
                    SET active_version = ?, active_epoch = ?, updated_at = ?
                    WHERE singleton_id = 1
                    """,
                    (int(target_version), new_epoch, now),
                )
                self._conn.execute(
                    """
                    UPDATE heal_sessions
                    SET state = ?, updated_at = ?
                    WHERE state = ? AND locked_policy_epoch != ?
                    """,
                    (SessionState.INVALIDATED.value, now, SessionState.OPEN.value, new_epoch),
                )
                self._conn.execute("COMMIT")
                return self._row_to_topology(target_row, int(target_version), new_epoch)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def open_session(self, session_id: str, ne_id: str) -> HealSessionCheckpoint:
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                active_ver, active_epoch = self._active_meta_unlocked()
                self._conn.execute(
                    """
                    INSERT INTO heal_sessions (
                        session_id, ne_id, locked_topology_version, locked_policy_epoch,
                        state, byte_watermark, frame_watermark, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, 0, 0, ?, ?)
                    """,
                    (session_id, ne_id, active_ver, active_epoch, SessionState.OPEN.value, now, now),
                )
                self._conn.execute("COMMIT")
                return HealSessionCheckpoint(
                    session_id=session_id,
                    ne_id=ne_id,
                    locked_topology_version=active_ver,
                    locked_policy_epoch=active_epoch,
                    state=SessionState.OPEN,
                    byte_watermark=0,
                    frame_watermark=0,
                    created_at=now,
                    updated_at=now,
                )
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_session(self, session_id: str) -> HealSessionCheckpoint:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM heal_sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if row is None:
                raise SessionNotFoundError(f"Unknown healing session: {session_id}")
            return HealSessionCheckpoint(
                session_id=str(row["session_id"]),
                ne_id=str(row["ne_id"]),
                locked_topology_version=int(row["locked_topology_version"]),
                locked_policy_epoch=int(row["locked_policy_epoch"]),
                state=SessionState(str(row["state"])),
                byte_watermark=int(row["byte_watermark"]),
                frame_watermark=int(row["frame_watermark"]),
                created_at=float(row["created_at"]),
                updated_at=float(row["updated_at"]),
            )

    def advance_watermark(
        self,
        session_id: str,
        byte_watermark: int,
        frame_watermark: int,
        state: SessionState | None = None,
    ) -> HealSessionCheckpoint:
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT * FROM heal_sessions WHERE session_id = ?", (session_id,)
                ).fetchone()
                if row is None:
                    raise SessionNotFoundError(f"Unknown healing session: {session_id}")
                new_bytes = max(int(row["byte_watermark"]), int(byte_watermark))
                new_frames = max(int(row["frame_watermark"]), int(frame_watermark))
                next_state = state.value if state is not None else str(row["state"])
                self._conn.execute(
                    """
                    UPDATE heal_sessions
                    SET byte_watermark = ?, frame_watermark = ?, state = ?, updated_at = ?
                    WHERE session_id = ?
                    """,
                    (new_bytes, new_frames, next_state, now, session_id),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return self.get_session(session_id)

    def is_session_topology_current(self, session_id: str) -> bool:
        with self._lock:
            active_ver, active_epoch = self._active_meta_unlocked()
            row = self._conn.execute(
                "SELECT locked_topology_version, locked_policy_epoch, state FROM heal_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            if row is None:
                return False
            return (
                int(row["locked_topology_version"]) == active_ver
                and int(row["locked_policy_epoch"]) == active_epoch
                and str(row["state"]) == SessionState.OPEN.value
            )

    def _expire_leases_unlocked(self, now_ts: float) -> None:
        """Delete leases whose TTL elapsed, and drop orders they were held for."""
        expired = self._conn.execute(
            "SELECT ne_id, order_id FROM ne_mutex_leases WHERE expires_at <= ?",
            (float(now_ts),),
        ).fetchall()
        if not expired:
            return
        self._conn.execute("DELETE FROM ne_mutex_leases WHERE expires_at <= ?", (float(now_ts),))
        expired_order_ids = [str(row["order_id"]) for row in expired]
        self._conn.execute(
            f"UPDATE dispatch_orders SET status = ? WHERE order_id IN ({','.join('?' for _ in expired_order_ids)}) "
            "AND status = ?",
            (OrderStatus.ROLLED_BACK.value, *expired_order_ids, OrderStatus.COMMITTED.value),
        )

    def list_active_leases(self, now_ts: float | None = None) -> list[NeMutexLease]:
        cutoff = time.time() if now_ts is None else float(now_ts)
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM ne_mutex_leases WHERE expires_at > ? ORDER BY ne_id ASC",
                (cutoff,),
            ).fetchall()
            return [
                NeMutexLease(
                    ne_id=str(row["ne_id"]),
                    session_id=str(row["session_id"]),
                    order_id=str(row["order_id"]),
                    topology_version=int(row["topology_version"]),
                    command=str(row["command"]),
                    acquired_at=float(row["acquired_at"]),
                    expires_at=float(row["expires_at"]),
                )
                for row in rows
            ]

    def release_lease(self, ne_id: str, session_id: str | None = None) -> bool:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if session_id is None:
                    cur = self._conn.execute("DELETE FROM ne_mutex_leases WHERE ne_id = ?", (ne_id,))
                else:
                    cur = self._conn.execute(
                        "DELETE FROM ne_mutex_leases WHERE ne_id = ? AND session_id = ?",
                        (ne_id, session_id),
                    )
                self._conn.execute("COMMIT")
                return cur.rowcount > 0
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def commit_dispatch_order_atomic(
        self,
        idempotency_key: str,
        session_id: str,
        ne_id: str,
        action_seq: int,
        command: str,
        params: dict[str, Any],
        rollback: dict[str, Any] | None,
        expected_topology_version: int,
        expected_policy_epoch: int,
        risk_level: str,
        is_disruptive: bool,
        byte_watermark: int,
        frame_watermark: int,
        lease_ttl_seconds: float = 300.0,
    ) -> tuple[DispatchOrderRecord, bool]:
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                dup = self._conn.execute(
                    "SELECT * FROM dispatch_orders WHERE idempotency_key = ?",
                    (idempotency_key,),
                ).fetchone()
                if dup is not None:
                    self._conn.execute("COMMIT")
                    return self._row_to_order(dup, status_override=OrderStatus.DEDUPLICATED), True

                active_ver, active_epoch = self._active_meta_unlocked()
                sess = self._conn.execute(
                    "SELECT * FROM heal_sessions WHERE session_id = ?", (session_id,)
                ).fetchone()
                if sess is None:
                    raise SessionNotFoundError(f"Unknown healing session: {session_id}")

                if (
                    active_ver != int(expected_topology_version)
                    or active_epoch != int(expected_policy_epoch)
                    or int(sess["locked_topology_version"]) != active_ver
                    or int(sess["locked_policy_epoch"]) != active_epoch
                    or str(sess["state"]) == SessionState.INVALIDATED.value
                ):
                    self._conn.execute(
                        "UPDATE heal_sessions SET state = ?, updated_at = ? WHERE session_id = ?",
                        (SessionState.INVALIDATED.value, now, session_id),
                    )
                    self._conn.execute("COMMIT")
                    raise TopologyDriftError(
                        f"Session {session_id} locked on v{expected_topology_version}/e{expected_policy_epoch}, "
                        f"active is v{active_ver}/e{active_epoch}"
                    )

                topo_row = self._conn.execute(
                    "SELECT * FROM topology_policies WHERE version = ?", (active_ver,)
                ).fetchone()
                topo = self._row_to_topology(topo_row, active_ver, active_epoch)

                order_digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:12]
                order_id = f"WO-{active_ver}-{order_digest}"

                lease_reused = False
                if is_disruptive:
                    self._expire_leases_unlocked(now)

                    # Same-station continuation: a prior committed action on this NE may
                    # still hold the lease (e.g. a rolled-back step awaiting another reset).
                    # A later reset from another session on the same NE may take it over;
                    # cross-NE neighbor exclusion and the cluster ceiling still apply.
                    own_lease = self._conn.execute(
                        "SELECT * FROM ne_mutex_leases WHERE ne_id = ? AND session_id = ?",
                        (ne_id, session_id),
                    ).fetchone()
                    takeover_row = None
                    if own_lease is None:
                        takeover_row = self._conn.execute(
                            "SELECT * FROM ne_mutex_leases WHERE ne_id = ? AND session_id != ?",
                            (ne_id, session_id),
                        ).fetchone()

                    neighbors = topo.neighbors_of(ne_id)
                    check_nodes = list(neighbors)
                    if check_nodes:
                        placeholders = ",".join("?" for _ in check_nodes)
                        conflict_row = self._conn.execute(
                            f"SELECT ne_id, session_id, order_id FROM ne_mutex_leases "
                            f"WHERE ne_id IN ({placeholders}) AND session_id != ?",
                            (*check_nodes, session_id),
                        ).fetchone()
                        if conflict_row is not None:
                            raise MutexLeaseConflictError(
                                f"NE {ne_id} blocked by active lease on Xn neighbor {conflict_row['ne_id']} "
                                f"(order {conflict_row['order_id']})"
                            )

                    occupying = {
                        str(row["ne_id"])
                        for row in self._conn.execute(
                            "SELECT ne_id FROM ne_mutex_leases WHERE session_id != ?",
                            (session_id,),
                        ).fetchall()
                    }
                    if takeover_row is not None:
                        occupying.discard(ne_id)
                    if len(occupying) >= topo.max_cluster_disruptive:
                        raise MutexLeaseConflictError(
                            f"Cluster disruptive quota {topo.max_cluster_disruptive} reached"
                        )

                    if takeover_row is not None:
                        self._conn.execute(
                            "UPDATE dispatch_orders SET status = ? WHERE order_id = ? AND status = ?",
                            (
                                OrderStatus.ROLLED_BACK.value,
                                str(takeover_row["order_id"]),
                                OrderStatus.COMMITTED.value,
                            ),
                        )
                        self._conn.execute(
                            "DELETE FROM ne_mutex_leases WHERE ne_id = ? AND session_id != ?",
                            (ne_id, session_id),
                        )
                        lease_reused = True
                    elif own_lease is not None:
                        lease_reused = True

                    self._conn.execute(
                        """
                        INSERT OR REPLACE INTO ne_mutex_leases (
                            ne_id, session_id, order_id, topology_version, command, acquired_at, expires_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (ne_id, session_id, order_id, active_ver, command, now, now + float(lease_ttl_seconds)),
                    )

                params_json = json.dumps(params, ensure_ascii=False, sort_keys=True)
                rollback_json = (
                    json.dumps(rollback, ensure_ascii=False, sort_keys=True)
                    if rollback is not None
                    else None
                )
                self._conn.execute(
                    """
                    INSERT INTO dispatch_orders (
                        order_id, idempotency_key, session_id, ne_id, action_seq, command,
                        params_json, rollback_json, topology_version, risk_level, status, created_at,
                        is_disruptive, lease_reused
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        order_id,
                        idempotency_key,
                        session_id,
                        ne_id,
                        int(action_seq),
                        command,
                        params_json,
                        rollback_json,
                        active_ver,
                        risk_level,
                        OrderStatus.COMMITTED.value,
                        now,
                        1 if is_disruptive else 0,
                        1 if lease_reused else 0,
                    ),
                )
                new_bytes = max(int(sess["byte_watermark"]), int(byte_watermark))
                new_frames = max(int(sess["frame_watermark"]), int(frame_watermark))
                self._conn.execute(
                    """
                    UPDATE heal_sessions
                    SET byte_watermark = ?, frame_watermark = ?, updated_at = ?
                    WHERE session_id = ?
                    """,
                    (new_bytes, new_frames, now, session_id),
                )
                inserted = self._conn.execute(
                    "SELECT * FROM dispatch_orders WHERE order_id = ?", (order_id,)
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_order(inserted), False
            except TopologyDriftError:
                raise
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def _row_to_order(
        self, row: sqlite3.Row, status_override: OrderStatus | None = None
    ) -> DispatchOrderRecord:
        columns = row.keys()
        return DispatchOrderRecord(
            order_id=str(row["order_id"]),
            idempotency_key=str(row["idempotency_key"]),
            session_id=str(row["session_id"]),
            ne_id=str(row["ne_id"]),
            action_seq=int(row["action_seq"]),
            command=str(row["command"]),
            params=decode_json_dict(row["params_json"]) or {},
            rollback=decode_json_dict(row["rollback_json"]),
            topology_version=int(row["topology_version"]),
            risk_level=str(row["risk_level"]),
            status=status_override or OrderStatus(str(row["status"])),
            created_at=float(row["created_at"]),
            is_disruptive=bool(row["is_disruptive"]) if "is_disruptive" in columns else False,
            lease_reused=bool(row["lease_reused"]) if "lease_reused" in columns else False,
        )

    def complete_dispatch_order_atomic(
        self,
        order_id: str,
        *,
        followup_pending: bool | None = None,
        waiting_demand: int = 0,
        hold_while_followup_pending: bool = True,
        min_hold_remaining_seconds: float = 0.0,
    ) -> LeaseCompletionResult:
        """Mark a committed order as completed and arbitrate its station's lease.

        Completion frees the cluster slot in the common case.  When follow-on
        steps for the *same* station are still pending, the slot may stay
        protected for the station's in-progress recovery -- but only while the
        lease still has TTL left and no other station is actively waiting for a
        disruptive slot.  A waiting station always wins: holding a slot would
        otherwise drag a station that is due for repair.

        ``followup_pending`` defaults to the durable record of any other
        committed disruptive order on the same NE; pass ``True`` when the next
        step exists but is not yet ready, and ``False`` to force release.
        """
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT * FROM dispatch_orders WHERE order_id = ?", (order_id,)
                ).fetchone()
                if row is None:
                    raise OrderNotFoundError(f"Unknown dispatch order: {order_id}")

                ne_id = str(row["ne_id"])
                already_completed = str(row["status"]) == OrderStatus.COMPLETED.value
                self._conn.execute(
                    "UPDATE dispatch_orders SET status = ? WHERE order_id = ?",
                    (OrderStatus.COMPLETED.value, order_id),
                )

                now = time.time()
                self._expire_leases_unlocked(now)
                lease_row = self._conn.execute(
                    "SELECT * FROM ne_mutex_leases WHERE ne_id = ?", (ne_id,)
                ).fetchone()
                if lease_row is None:
                    return self._finish_completion(
                        row,
                        LeaseArbitrationDecision(
                            action=LeaseCompletionAction.RELEASE,
                            ne_id=ne_id,
                            order_id=order_id,
                            reason="Station holds no active lease (already released or superseded)",
                        ),
                        released=False,
                        now=now,
                    )

                # Pending follow-on steps are the other committed disruptive orders
                # on the same NE that were staged after this one, whether from this
                # session's seal batch or from another session continuing the station.
                # Rows written before the is_disruptive column existed are recognized
                # by their high/critical risk level.
                pending_ids = tuple(
                    str(p["order_id"])
                    for p in self._conn.execute(
                        "SELECT order_id FROM dispatch_orders "
                        "WHERE ne_id = ? AND (is_disruptive = 1 OR risk_level IN ('high', 'critical')) "
                        "AND status = ? AND order_id != ? "
                        "AND (created_at, action_seq) > (?, ?) "
                        "ORDER BY created_at ASC, action_seq ASC",
                        (
                            ne_id,
                            OrderStatus.COMMITTED.value,
                            order_id,
                            float(row["created_at"]),
                            int(row["action_seq"]),
                        ),
                    ).fetchall()
                )
                has_followup = bool(pending_ids) if followup_pending is None else bool(followup_pending)
                remaining_ttl = float(lease_row["expires_at"]) - now
                holds_lease = str(lease_row["order_id"]) == order_id

                if not holds_lease:
                    # A later step on this station already took the lease over; that
                    # step protects the in-progress recovery now.
                    return self._finish_completion(
                        row,
                        LeaseArbitrationDecision(
                            action=LeaseCompletionAction.HOLD,
                            ne_id=ne_id,
                            order_id=order_id,
                            reason=(
                                "Station lease is held by successor order "
                                f"{lease_row['order_id']}; this order's completion changes nothing"
                            ),
                            retained_pending_order_ids=pending_ids,
                        ),
                        released=False,
                        now=now,
                    )

                if int(waiting_demand) > 0:
                    self._conn.execute("DELETE FROM ne_mutex_leases WHERE ne_id = ?", (ne_id,))
                    return self._finish_completion(
                        row,
                        LeaseArbitrationDecision(
                            action=LeaseCompletionAction.RELEASE,
                            ne_id=ne_id,
                            order_id=order_id,
                            reason=(
                                "Other stations are waiting for a disruptive slot; releasing "
                                "immediately instead of protecting pending follow-on steps"
                            ),
                            retained_pending_order_ids=pending_ids,
                        ),
                        released=True,
                        now=now,
                    )

                if already_completed and followup_pending is None and has_followup:
                    return self._finish_completion(
                        row,
                        LeaseArbitrationDecision(
                            action=LeaseCompletionAction.HOLD,
                            ne_id=ne_id,
                            order_id=order_id,
                            reason="Order already confirmed; pending follow-up keeps the hold unchanged",
                            retained_pending_order_ids=pending_ids,
                        ),
                        released=False,
                        now=now,
                    )
                if (
                    hold_while_followup_pending
                    and has_followup
                    and remaining_ttl > float(min_hold_remaining_seconds)
                ):
                    return self._finish_completion(
                        row,
                        LeaseArbitrationDecision(
                            action=LeaseCompletionAction.HOLD,
                            ne_id=ne_id,
                            order_id=order_id,
                            reason=(
                                "Follow-on steps for the same station are not ready yet; "
                                f"holding the slot for {remaining_ttl:.3f}s to protect in-progress recovery"
                            ),
                            retained_pending_order_ids=pending_ids,
                        ),
                        released=False,
                        now=now,
                    )

                self._conn.execute("DELETE FROM ne_mutex_leases WHERE ne_id = ?", (ne_id,))
                reason = (
                    "Completed order released its slot; follow-on steps remain pending "
                    "but release policy frees the cluster quota"
                    if has_followup
                    else "Completed order released the NE lease and cluster slot"
                )
                return self._finish_completion(
                    row,
                    LeaseArbitrationDecision(
                        action=LeaseCompletionAction.RELEASE,
                        ne_id=ne_id,
                        order_id=order_id,
                        reason=reason,
                        retained_pending_order_ids=pending_ids,
                    ),
                    released=True,
                    now=now,
                )
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def _finish_completion(
        self,
        row: sqlite3.Row,
        decision: LeaseArbitrationDecision,
        *,
        released: bool,
        now: float,
    ) -> LeaseCompletionResult:
        self._conn.execute("COMMIT")
        return LeaseCompletionResult(
            order=self._row_to_order(row, status_override=OrderStatus.COMPLETED),
            action=decision.action,
            released_lease=released,
            decision=decision,
            active_lease_count=self._count_active_leases_unlocked(now),
        )

    def _count_active_leases_unlocked(self, now_ts: float) -> int:
        row = self._conn.execute(
            "SELECT COUNT(*) AS cnt FROM ne_mutex_leases WHERE expires_at > ?",
            (float(now_ts),),
        ).fetchone()
        return int(row["cnt"])

    def list_orders(self, session_id: str | None = None) -> list[DispatchOrderRecord]:
        with self._lock:
            if session_id is None:
                rows = self._conn.execute(
                    "SELECT * FROM dispatch_orders ORDER BY created_at ASC, action_seq ASC"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM dispatch_orders WHERE session_id = ? ORDER BY action_seq ASC",
                    (session_id,),
                ).fetchall()
            return [self._row_to_order(row) for row in rows]

    def record_quarantine(
        self,
        session_id: str,
        ne_id: str,
        topology_version: int,
        fault_code: str,
        byte_offset: int,
        raw_excerpt: str,
        detail: str,
    ) -> QuarantineEntry:
        now = time.time()
        clipped_excerpt = raw_excerpt[:240]
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                # Several frames rejected within the same clock tick must all be
                # recorded; derive a collision-free entry id from a sequence scoped
                # to the record's own timestamp second.
                tick = int(now)
                existing = self._conn.execute(
                    "SELECT COALESCE(MAX(entry_seq), 0) AS mx FROM quarantine_records "
                    "WHERE entry_tick = ?",
                    (tick,),
                ).fetchone()
                entry_seq = int(existing["mx"]) + 1
                raw_seed = (
                    f"{session_id}|{fault_code}|{byte_offset}|{tick}|{entry_seq}|"
                    f"{clipped_excerpt}"
                )
                entry_id = f"QR-{hashlib.sha256(raw_seed.encode('utf-8')).hexdigest()[:12]}"
                self._conn.execute(
                    """
                    INSERT INTO quarantine_records (
                        entry_id, session_id, ne_id, topology_version, fault_code,
                        byte_offset, raw_excerpt, detail, created_at, entry_tick, entry_seq
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        entry_id,
                        session_id,
                        ne_id,
                        int(topology_version),
                        fault_code,
                        int(byte_offset),
                        clipped_excerpt,
                        detail,
                        now,
                        tick,
                        entry_seq,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return QuarantineEntry(
            entry_id=entry_id,
            session_id=session_id,
            ne_id=ne_id,
            topology_version=int(topology_version),
            fault_code=fault_code,
            byte_offset=int(byte_offset),
            raw_excerpt=clipped_excerpt,
            detail=detail,
            created_at=now,
        )

    def list_quarantine(self, session_id: str | None = None) -> list[QuarantineEntry]:
        with self._lock:
            if session_id is None:
                rows = self._conn.execute(
                    "SELECT * FROM quarantine_records ORDER BY created_at ASC"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM quarantine_records WHERE session_id = ? ORDER BY created_at ASC",
                    (session_id,),
                ).fetchall()
            return [
                QuarantineEntry(
                    entry_id=str(row["entry_id"]),
                    session_id=str(row["session_id"]),
                    ne_id=str(row["ne_id"]),
                    topology_version=int(row["topology_version"]),
                    fault_code=str(row["fault_code"]),
                    byte_offset=int(row["byte_offset"]),
                    raw_excerpt=str(row["raw_excerpt"]),
                    detail=str(row["detail"]),
                    created_at=float(row["created_at"]),
                )
                for row in rows
            ]
