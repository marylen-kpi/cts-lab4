from __future__ import annotations

import json
import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from app.models import InternalExportItem, TableCreate, TableInfo, WALEntry


class TableAlreadyExistsError(RuntimeError):
    pass


class TableNotFoundError(RuntimeError):
    pass


class ItemAlreadyExistsError(RuntimeError):
    pass


class ItemNotFoundError(RuntimeError):
    pass


@dataclass(frozen=True)
class StoredItemMeta:
    exists: bool
    is_deleted: bool
    value: Any
    version_ts_ms: int
    version_seq: int
    version_node: str


class SQLiteStorage:
    def __init__(self, db_path: str) -> None:
        if db_path != ":memory:":
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS tables_meta (
                    name TEXT PRIMARY KEY,
                    partition_key_name TEXT NOT NULL,
                    sort_key_name TEXT,
                    description TEXT NOT NULL DEFAULT ''
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS items (
                    table_name TEXT NOT NULL,
                    partition_key TEXT NOT NULL,
                    sort_key TEXT NOT NULL DEFAULT '',
                    value_json TEXT,
                    version_ts_ms INTEGER NOT NULL,
                    version_seq INTEGER NOT NULL,
                    version_node TEXT NOT NULL DEFAULT '',
                    is_deleted INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (table_name, partition_key, sort_key)
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS replica_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
                """
            )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _get_state_int_unlocked(self, key: str, default: int = 0) -> int:
        row = self._conn.execute(
            "SELECT value FROM replica_state WHERE key = ?",
            (key,),
        ).fetchone()
        if row is None:
            return default
        return int(row["value"])

    def _set_state_unlocked(self, key: str, value: str) -> None:
        self._conn.execute(
            """
            INSERT INTO replica_state (key, value)
            VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, value),
        )

    def get_wal_offset(self) -> int:
        with self._lock:
            return self._get_state_int_unlocked("wal_offset", 0)

    def get_last_applied_ts_ms(self) -> int:
        with self._lock:
            return self._get_state_int_unlocked("last_ts_ms", 0)

    def count_active_items(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM items WHERE is_deleted = 0"
            ).fetchone()
        return int(row["cnt"]) if row is not None else 0

    def list_all_active_items(self) -> list[InternalExportItem]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT table_name, partition_key, sort_key, value_json, version_ts_ms, version_seq, version_node
                FROM items
                WHERE is_deleted = 0
                ORDER BY table_name ASC, partition_key ASC, sort_key ASC
                """
            ).fetchall()
        return [
            InternalExportItem(
                table_name=row["table_name"],
                partition_key=row["partition_key"],
                sort_key=row["sort_key"],
                value=None if row["value_json"] is None else json.loads(row["value_json"]),
                version_ts_ms=int(row["version_ts_ms"]),
                version_seq=int(row["version_seq"]),
                version_node=str(row["version_node"]),
            )
            for row in rows
        ]

    def create_table(self, spec: TableCreate) -> TableInfo:
        with self._lock:
            try:
                self._conn.execute(
                    """
                    INSERT INTO tables_meta (name, partition_key_name, sort_key_name, description)
                    VALUES (?, ?, ?, ?)
                    """,
                    (spec.name, spec.partition_key_name, spec.sort_key_name, spec.description),
                )
                self._conn.commit()
            except sqlite3.IntegrityError as exc:
                raise TableAlreadyExistsError(f"Table '{spec.name}' already exists") from exc
        return TableInfo(**spec.model_dump())

    def get_table(self, name: str) -> TableInfo:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT name, partition_key_name, sort_key_name, description
                FROM tables_meta
                WHERE name = ?
                """,
                (name,),
            ).fetchone()
        if row is None:
            raise TableNotFoundError(f"Table '{name}' not found")
        return TableInfo(
            name=row["name"],
            partition_key_name=row["partition_key_name"],
            sort_key_name=row["sort_key_name"],
            description=row["description"],
        )

    def list_tables(self) -> list[TableInfo]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT name, partition_key_name, sort_key_name, description
                FROM tables_meta
                ORDER BY name ASC
                """
            ).fetchall()
        return [
            TableInfo(
                name=row["name"],
                partition_key_name=row["partition_key_name"],
                sort_key_name=row["sort_key_name"],
                description=row["description"],
            )
            for row in rows
        ]

    def get_item_meta(self, table_name: str, partition_key: str, sort_key: str) -> StoredItemMeta:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT value_json, version_ts_ms, version_seq, version_node, is_deleted
                FROM items
                WHERE table_name = ? AND partition_key = ? AND sort_key = ?
                """,
                (table_name, partition_key, sort_key),
            ).fetchone()
        if row is None:
            return StoredItemMeta(
                exists=False,
                is_deleted=False,
                value=None,
                version_ts_ms=0,
                version_seq=0,
                version_node="",
            )
        is_deleted = bool(row["is_deleted"])
        value = None if is_deleted or row["value_json"] is None else json.loads(row["value_json"])
        return StoredItemMeta(
            exists=not is_deleted,
            is_deleted=is_deleted,
            value=value,
            version_ts_ms=int(row["version_ts_ms"]),
            version_seq=int(row["version_seq"]),
            version_node=str(row["version_node"]),
        )

    def merge_lww(
        self,
        table_name: str,
        partition_key: str,
        sort_key: str,
        value: Any,
        is_deleted: bool,
        version_ts_ms: int,
        version_seq: int,
        version_node: str,
    ) -> tuple[bool, StoredItemMeta]:
        """Deterministic Last-Write-Wins merge by (version_ts_ms, version_seq, version_node)."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT value_json, version_ts_ms, version_seq, version_node, is_deleted
                FROM items
                WHERE table_name = ? AND partition_key = ? AND sort_key = ?
                """,
                (table_name, partition_key, sort_key),
            ).fetchone()

            incoming_tuple = (version_ts_ms, version_seq, version_node)
            if row is not None:
                existing_tuple = (
                    int(row["version_ts_ms"]),
                    int(row["version_seq"]),
                    str(row["version_node"]),
                )
                if incoming_tuple <= existing_tuple:
                    ex_del = bool(row["is_deleted"])
                    ex_val = None if ex_del or row["value_json"] is None else json.loads(row["value_json"])
                    return False, StoredItemMeta(
                        exists=not ex_del,
                        is_deleted=ex_del,
                        value=ex_val,
                        version_ts_ms=existing_tuple[0],
                        version_seq=existing_tuple[1],
                        version_node=existing_tuple[2],
                    )

            del_int = 1 if is_deleted else 0
            encoded = None if is_deleted else json.dumps(value, ensure_ascii=False)
            self._conn.execute(
                """
                INSERT INTO items (
                    table_name, partition_key, sort_key, value_json,
                    version_ts_ms, version_seq, version_node, is_deleted
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(table_name, partition_key, sort_key) DO UPDATE SET
                    value_json = excluded.value_json,
                    version_ts_ms = excluded.version_ts_ms,
                    version_seq = excluded.version_seq,
                    version_node = excluded.version_node,
                    is_deleted = excluded.is_deleted
                """,
                (table_name, partition_key, sort_key, encoded, version_ts_ms, version_seq, version_node, del_int),
            )
            last_ts = max(self._get_state_int_unlocked("last_ts_ms", 0), version_ts_ms)
            self._set_state_unlocked("last_ts_ms", str(last_ts))
            self._conn.commit()
            return True, StoredItemMeta(
                exists=not is_deleted,
                is_deleted=is_deleted,
                value=None if is_deleted else value,
                version_ts_ms=version_ts_ms,
                version_seq=version_seq,
                version_node=version_node,
            )

    def apply_wal_entry(self, entry: WALEntry) -> bool:
        """Apply WAL entry with LWW check and persist wal_offset atomically."""
        with self._lock:
            current_offset = self._get_state_int_unlocked("wal_offset", 0)
            if entry.offset <= current_offset:
                return False

            existing = self._conn.execute(
                """
                SELECT version_ts_ms, version_seq, version_node
                FROM items
                WHERE table_name = ? AND partition_key = ? AND sort_key = ?
                """,
                (entry.table_name, entry.partition_key, entry.sort_key),
            ).fetchone()

            incoming_version = (entry.version_ts_ms, entry.version_seq, entry.version_node)
            should_apply = existing is None or incoming_version > (
                int(existing["version_ts_ms"]),
                int(existing["version_seq"]),
                str(existing["version_node"]),
            )
            if should_apply:
                is_deleted = 1 if entry.op == "DELETE" else 0
                encoded = None if is_deleted else json.dumps(entry.value, ensure_ascii=False)
                self._conn.execute(
                    """
                    INSERT INTO items (
                        table_name, partition_key, sort_key, value_json,
                        version_ts_ms, version_seq, version_node, is_deleted
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(table_name, partition_key, sort_key) DO UPDATE SET
                        value_json = excluded.value_json,
                        version_ts_ms = excluded.version_ts_ms,
                        version_seq = excluded.version_seq,
                        version_node = excluded.version_node,
                        is_deleted = excluded.is_deleted
                    """,
                    (
                        entry.table_name,
                        entry.partition_key,
                        entry.sort_key,
                        encoded,
                        entry.version_ts_ms,
                        entry.version_seq,
                        entry.version_node,
                        is_deleted,
                    ),
                )

            self._set_state_unlocked("wal_offset", str(entry.offset))
            last_ts = max(self._get_state_int_unlocked("last_ts_ms", 0), entry.version_ts_ms)
            self._set_state_unlocked("last_ts_ms", str(last_ts))
            self._conn.commit()
            return True

    def _next_local_version_unlocked(self, client_ts_ms: int | None = None) -> tuple[int, int]:
        seq = self._get_state_int_unlocked("local_seq", 0) + 1
        prev_ts = self._get_state_int_unlocked("last_ts_ms", 0)
        ts_ms = client_ts_ms if client_ts_ms is not None else max(int(time.time() * 1000), prev_ts)
        self._set_state_unlocked("local_seq", str(seq))
        if ts_ms > prev_ts:
            self._set_state_unlocked("last_ts_ms", str(ts_ms))
        return ts_ms, seq

    def create_item_local(
        self,
        table_name: str,
        partition_key: str,
        sort_key: str,
        value: Any,
        client_ts_ms: int | None = None,
    ) -> tuple[int, int, bool, str | None, Any]:
        with self._lock:
            existing = self._conn.execute(
                """
                SELECT value_json, version_ts_ms, version_seq, is_deleted
                FROM items
                WHERE table_name = ? AND partition_key = ? AND sort_key = ?
                """,
                (table_name, partition_key, sort_key),
            ).fetchone()
            if existing is not None and not bool(existing["is_deleted"]):
                if client_ts_ms is None:
                    raise ItemAlreadyExistsError("Item already exists")
                ex_ts = int(existing["version_ts_ms"])
                ex_seq = int(existing["version_seq"])
                if client_ts_ms < ex_ts:
                    ex_val = None if existing["value_json"] is None else json.loads(existing["value_json"])
                    return ex_ts, ex_seq, True, "existing", ex_val

            ts_ms, seq = self._next_local_version_unlocked(client_ts_ms)
            encoded = json.dumps(value, ensure_ascii=False)
            conflict = existing is not None and not bool(existing["is_deleted"])
            self._conn.execute(
                """
                INSERT INTO items (
                    table_name, partition_key, sort_key, value_json,
                    version_ts_ms, version_seq, version_node, is_deleted
                )
                VALUES (?, ?, ?, ?, ?, ?, 'local', 0)
                ON CONFLICT(table_name, partition_key, sort_key) DO UPDATE SET
                    value_json = excluded.value_json,
                    version_ts_ms = excluded.version_ts_ms,
                    version_seq = excluded.version_seq,
                    version_node = excluded.version_node,
                    is_deleted = 0
                """,
                (table_name, partition_key, sort_key, encoded, ts_ms, seq),
            )
            self._conn.commit()
            return ts_ms, seq, conflict, ("incoming" if conflict else None), value

    def update_item_local(
        self,
        table_name: str,
        partition_key: str,
        sort_key: str,
        value: Any,
        client_ts_ms: int | None = None,
    ) -> tuple[int, int, bool, str | None, Any]:
        with self._lock:
            existing = self._conn.execute(
                """
                SELECT value_json, version_ts_ms, version_seq, is_deleted
                FROM items
                WHERE table_name = ? AND partition_key = ? AND sort_key = ?
                """,
                (table_name, partition_key, sort_key),
            ).fetchone()
            if existing is None or bool(existing["is_deleted"]):
                raise ItemNotFoundError("Item not found")
            ex_ts = int(existing["version_ts_ms"])
            ex_seq = int(existing["version_seq"])
            if client_ts_ms is not None and client_ts_ms < ex_ts:
                ex_val = None if existing["value_json"] is None else json.loads(existing["value_json"])
                return ex_ts, ex_seq, True, "existing", ex_val

            ts_ms, seq = self._next_local_version_unlocked(client_ts_ms)
            encoded = json.dumps(value, ensure_ascii=False)
            self._conn.execute(
                """
                UPDATE items
                SET value_json = ?, version_ts_ms = ?, version_seq = ?, version_node = 'local', is_deleted = 0
                WHERE table_name = ? AND partition_key = ? AND sort_key = ?
                """,
                (encoded, ts_ms, seq, table_name, partition_key, sort_key),
            )
            self._conn.commit()
            return ts_ms, seq, False, None, value

    def delete_item_local(
        self,
        table_name: str,
        partition_key: str,
        sort_key: str,
        client_ts_ms: int | None = None,
    ) -> tuple[int, int, bool, str | None]:
        with self._lock:
            existing = self._conn.execute(
                """
                SELECT version_ts_ms, version_seq, is_deleted
                FROM items
                WHERE table_name = ? AND partition_key = ? AND sort_key = ?
                """,
                (table_name, partition_key, sort_key),
            ).fetchone()
            if existing is None or bool(existing["is_deleted"]):
                raise ItemNotFoundError("Item not found")
            ex_ts = int(existing["version_ts_ms"])
            ex_seq = int(existing["version_seq"])
            if client_ts_ms is not None and client_ts_ms < ex_ts:
                return ex_ts, ex_seq, True, "existing"

            ts_ms, seq = self._next_local_version_unlocked(client_ts_ms)
            self._conn.execute(
                """
                UPDATE items
                SET value_json = NULL, version_ts_ms = ?, version_seq = ?, version_node = 'local', is_deleted = 1
                WHERE table_name = ? AND partition_key = ? AND sort_key = ?
                """,
                (ts_ms, seq, table_name, partition_key, sort_key),
            )
            self._conn.commit()
            return ts_ms, seq, False, None

    def query_partition(
        self,
        table_name: str,
        partition_key: str,
        include_deleted: bool = False,
    ) -> list[tuple[str, bool, Any, int, int, str]]:
        with self._lock:
            if include_deleted:
                rows = self._conn.execute(
                    """
                    SELECT sort_key, is_deleted, value_json, version_ts_ms, version_seq, version_node
                    FROM items
                    WHERE table_name = ? AND partition_key = ?
                    ORDER BY sort_key ASC
                    """,
                    (table_name, partition_key),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT sort_key, is_deleted, value_json, version_ts_ms, version_seq, version_node
                    FROM items
                    WHERE table_name = ? AND partition_key = ? AND is_deleted = 0
                    ORDER BY sort_key ASC
                    """,
                    (table_name, partition_key),
                ).fetchall()
        result: list[tuple[str, bool, Any, int, int, str]] = []
        for row in rows:
            is_del = bool(row["is_deleted"])
            val = None if is_del or row["value_json"] is None else json.loads(row["value_json"])
            result.append(
                (
                    row["sort_key"],
                    is_del,
                    val,
                    int(row["version_ts_ms"]),
                    int(row["version_seq"]),
                    str(row["version_node"]),
                )
            )
        return result