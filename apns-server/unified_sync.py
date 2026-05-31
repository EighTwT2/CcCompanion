"""
Sidecar sync for the unified history bus.

This module never participates in CCC prompt/runtime flow. It only mirrors
completed ChatHistory turns into unified.db when explicitly enabled.
"""
from __future__ import annotations

import logging
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable


logger = logging.getLogger("cc-apns-server.unified_sync")


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS unified_turns (
  id               INTEGER PRIMARY KEY AUTOINCREMENT,
  source           TEXT    NOT NULL CHECK (source IN ('home-mcp', 'ccc')),
  role             TEXT    NOT NULL CHECK (role IN ('user', 'assistant')),
  text             TEXT    NOT NULL,
  ts               TEXT    NOT NULL,
  session_id       TEXT    NOT NULL,
  thinking         TEXT,
  input_tokens     INTEGER,
  output_tokens    INTEGER,
  model_provider   TEXT,
  model_id         TEXT,
  duration_ms      INTEGER,
  first_token_ms   INTEGER,
  ccc_source       TEXT,
  source_message_id TEXT,
  status           TEXT    NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'deleted')),
  updated_at       TEXT    NOT NULL DEFAULT (datetime('now')),
  deleted_at       TEXT,
  superseded_by    INTEGER,
  edit_version     INTEGER NOT NULL DEFAULT 1,
  source_updated_at TEXT,
  created_at       TEXT    NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_unified_turns_ts
  ON unified_turns(ts);
CREATE INDEX IF NOT EXISTS idx_unified_turns_src_sess
  ON unified_turns(source, session_id, ts);
CREATE INDEX IF NOT EXISTS idx_unified_source_message
  ON unified_turns(source, source_message_id);
CREATE INDEX IF NOT EXISTS idx_unified_active_order
  ON unified_turns(source, session_id, status, ts);
CREATE INDEX IF NOT EXISTS idx_unified_superseded_by
  ON unified_turns(superseded_by);
"""


INSERT_SQL = """
INSERT INTO unified_turns
  (source, source_message_id, status, edit_version,
   role, text, ts, session_id,
   thinking, input_tokens, output_tokens,
   model_provider, model_id, duration_ms, first_token_ms, ccc_source,
   source_updated_at, deleted_at, superseded_by)
VALUES
  (:source, :source_message_id, 'active', 1,
   :role, :text, :ts, :session_id,
   :thinking, :input_tokens, :output_tokens,
   :model_provider, :model_id, :duration_ms, :first_token_ms, :ccc_source,
   :source_updated_at, NULL, NULL)
"""


def _ensure_unified_turns_v2(con: sqlite3.Connection) -> None:
    cols = {
        row[1] for row in con.execute("PRAGMA table_info(unified_turns)")
    }
    if "source_message_id" not in cols:
        con.execute("ALTER TABLE unified_turns ADD COLUMN source_message_id TEXT")
    if "status" not in cols:
        con.execute("ALTER TABLE unified_turns ADD COLUMN status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'deleted'))")
    if "updated_at" not in cols:
        con.execute("ALTER TABLE unified_turns ADD COLUMN updated_at TEXT NOT NULL DEFAULT (datetime('now'))")
    if "deleted_at" not in cols:
        con.execute("ALTER TABLE unified_turns ADD COLUMN deleted_at TEXT")
    if "superseded_by" not in cols:
        con.execute("ALTER TABLE unified_turns ADD COLUMN superseded_by INTEGER")
    if "edit_version" not in cols:
        con.execute("ALTER TABLE unified_turns ADD COLUMN edit_version INTEGER NOT NULL DEFAULT 1")
    if "source_updated_at" not in cols:
        con.execute("ALTER TABLE unified_turns ADD COLUMN source_updated_at TEXT")

    con.execute("CREATE INDEX IF NOT EXISTS idx_unified_source_message ON unified_turns(source, source_message_id)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_unified_active_order ON unified_turns(source, session_id, status, ts)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_unified_superseded_by ON unified_turns(superseded_by)")


class UnifiedSyncChatHistory:
    def __init__(
        self,
        inner: Any,
        *,
        enabled: bool,
        db_path: str | Path,
        session_id_provider: Callable[[], str],
    ):
        self._inner = inner
        self._enabled = bool(enabled)
        self._db_path = Path(db_path).expanduser()
        self._session_id_provider = session_id_provider

    def append(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        rec = self._inner.append(*args, **kwargs)
        if self._enabled:
            try:
                sync_to_unified_ccc_turn(
                    rec,
                    db_path=self._db_path,
                    session_id=self._session_id_provider(),
                )
            except Exception as exc:
                logger.warning("unified sync failed (non-fatal): %s", exc)
        return rec

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def sync_to_unified_ccc_turn(
    rec: dict[str, Any],
    *,
    db_path: str | Path,
    session_id: str,
) -> None:
    role = rec.get("role")
    if role not in ("user", "assistant"):
        return

    db_file = Path(db_path).expanduser()
    db_file.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(db_file))
    try:
        con.execute("PRAGMA journal_mode = WAL")
        con.executescript(SCHEMA_SQL)
        _ensure_unified_turns_v2(con)
        source_message_id = str(rec.get("id") or rec.get("ts") or datetime.now(timezone.utc).timestamp())
        source_updated_at = rec.get("ts") or datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds")
        con.execute(
            INSERT_SQL,
            {
                "source": "ccc",
                "source_message_id": source_message_id,
                "role": role,
                "text": str(rec.get("text") or ""),
                "ts": rec.get("ts") or datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds"),
                "session_id": session_id,
                "thinking": None,
                "input_tokens": None,
                "output_tokens": None,
                "model_provider": None,
                "model_id": None,
                "duration_ms": None,
                "first_token_ms": None,
                "ccc_source": rec.get("source"),
                "source_updated_at": source_updated_at,
            },
        )
        con.commit()
    finally:
        con.close()
