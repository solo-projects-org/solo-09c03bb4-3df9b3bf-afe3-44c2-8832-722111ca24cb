"""SQLite persistence and key-governance rules for the road-key app."""

import json
import os
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

from flask import current_app, g

from . import keys

MAX_KEY_COLUMNS = 8

# How long a writer waits for another connection's lock before giving up.
# Concurrent receipts/key switches serialize on ``BEGIN IMMEDIATE``; this
# pragma makes the loser wait for the winner's short transaction instead of
# failing immediately with "database is locked".
BUSY_TIMEOUT_MS = 10_000

# Process-wide serialization for write transactions in the threaded dev
# server / single-instance deployment.  ``BEGIN IMMEDIATE`` additionally
# serializes across processes (e.g. multiple gunicorn workers or containers
# sharing the volume).
_write_lock = threading.Lock()

SCHEMA = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS stations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    headers TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS batches (
    id TEXT PRIMARY KEY,
    station_id INTEGER NOT NULL REFERENCES stations(id) ON DELETE CASCADE,
    filename TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (status IN ('released', 'pending')),
    conflicts TEXT NOT NULL DEFAULT '[]',
    received_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS rows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    line_no INTEGER NOT NULL,
    data TEXT NOT NULL,
    UNIQUE (batch_id, line_no)
);

CREATE TABLE IF NOT EXISTS keysets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    station_id INTEGER NOT NULL REFERENCES stations(id) ON DELETE CASCADE,
    columns TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'proposed', 'retired')),
    note TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    activated_at TEXT,
    retired_at TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS keysets_one_active
    ON keysets(station_id) WHERE status = 'active';
CREATE UNIQUE INDEX IF NOT EXISTS keysets_one_proposed
    ON keysets(station_id) WHERE status = 'proposed';

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    station_id INTEGER NOT NULL REFERENCES stations(id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    message TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);
"""


def now():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def get_db():
    if "db" not in g:
        path = current_app.config["DATABASE"]
        directory = os.path.dirname(os.path.abspath(path))
        os.makedirs(directory, exist_ok=True)
        g.db = sqlite3.connect(path, timeout=BUSY_TIMEOUT_MS / 1000.0)
        g.db.row_factory = sqlite3.Row
        g.db.execute("PRAGMA foreign_keys = ON")
        g.db.execute("PRAGMA busy_timeout = %d" % BUSY_TIMEOUT_MS)
    return g.db


def close_db(_exception=None):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def _ensure_column(db, table, column, column_ddl):
    """Add a column to a database created by an older schema version."""
    existing = {row["name"] for row in db.execute("PRAGMA table_info(%s)" % table)}
    if column not in existing:
        db.execute("ALTER TABLE %s ADD COLUMN %s %s" % (table, column, column_ddl))


@contextmanager
def immediate_write(db):
    """Serialize a read-check-write receipt transaction atomically.

    Acquires the process write lock and takes SQLite's RESERVED lock with
    ``BEGIN IMMEDIATE`` before any gate read, so the dedup decision and the
    batch/rows/event inserts form one atomic unit.  Commits on success and
    rolls back *everything* (batch, detail rows and the receipt event) on any
    error; the batch id can then be uploaded again.
    """
    _write_lock.acquire()
    try:
        db.execute("BEGIN IMMEDIATE")
        try:
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
    finally:
        _write_lock.release()


def init_db(seed=True):
    db = get_db()
    db.executescript(SCHEMA)
    _ensure_column(db, "batches", "conflicts", "TEXT NOT NULL DEFAULT '[]'")
    db.commit()
    if seed and db.execute("SELECT COUNT(*) FROM stations").fetchone()[0] == 0:
        seed_demo(db)
        db.commit()
    _backfill_pending_conflicts(db)
    db.commit()


def _backfill_pending_conflicts(db):
    """Fill structured conflict JSON for pending rows from older databases.

    Batches created before the ``conflicts`` column existed only carried the
    human-readable note.  Pending batches were gated under the station's
    current active key (a successful key switch releases every pending batch,
    so any still-pending batch still matches the active key), so recomputing
    reproduces their receipt counterexamples.
    """
    for station in db.execute("SELECT id FROM stations").fetchall():
        station_id = station["id"]
        pending = db.execute(
            "SELECT id FROM batches WHERE station_id = ? AND status = 'pending' "
            "AND COALESCE(conflicts, '[]') = '[]'",
            (station_id,),
        ).fetchall()
        for batch in pending:
            problems, _reasons, _columns = gate_batch_problems(
                db, station_id, batch["id"])
            db.execute(
                "UPDATE batches SET conflicts = ? WHERE id = ?",
                (json.dumps(problems, ensure_ascii=False), batch["id"]),
            )


def log(db, station_id, kind, message, detail=None):
    db.execute(
        "INSERT INTO events (station_id, kind, message, detail, created_at) "
        "VALUES (?, ?, ?, ?, ?)",
        (station_id, kind, message,
         json.dumps(detail or {}, ensure_ascii=False), now()),
    )


# ---------------------------------------------------------------- stations

def create_station(name, headers):
    name = (name or "").strip()
    headers = [h.strip() for h in headers if h and h.strip()]
    if not name:
        raise ValueError("站名不能为空")
    if not headers:
        raise ValueError("表头不能为空")
    if len(headers) != len(set(headers)):
        raise ValueError("表头列名不能重复")
    db = get_db()
    cur = db.execute(
        "INSERT INTO stations (name, headers, created_at) VALUES (?, ?, ?)",
        (name, json.dumps(headers, ensure_ascii=False), now()),
    )
    log(db, cur.lastrowid, "station", "创建站点表头：" + "、".join(headers))
    db.commit()
    return cur.lastrowid


def get_station(station_id):
    db = get_db()
    row = db.execute("SELECT * FROM stations WHERE id = ?", (station_id,)).fetchone()
    if row is None:
        return None
    station = dict(row)
    station["headers"] = json.loads(station["headers"])
    return station


def list_stations():
    db = get_db()
    stations = []
    for row in db.execute("SELECT * FROM stations ORDER BY id").fetchall():
        station = dict(row)
        station["headers"] = json.loads(station["headers"])
        station["released"] = db.execute(
            "SELECT COUNT(*) FROM rows r JOIN batches b ON b.id = r.batch_id "
            "WHERE b.station_id = ? AND b.status = 'released'", (station["id"],)
        ).fetchone()[0]
        station["pending"] = db.execute(
            "SELECT COUNT(*) FROM rows r JOIN batches b ON b.id = r.batch_id "
            "WHERE b.station_id = ? AND b.status = 'pending'", (station["id"],)
        ).fetchone()[0]
        station["active"] = active_keyset(station["id"])
        stations.append(station)
    return stations


# ---------------------------------------------------------------- batches

def _row_records(db, station_id, released_only=False):
    sql = (
        "SELECT r.id, r.batch_id, r.line_no, r.data, b.status, b.filename "
        "FROM rows r JOIN batches b ON b.id = r.batch_id WHERE b.station_id = ?"
    )
    if released_only:
        sql += " AND b.status = 'released'"
    sql += " ORDER BY r.batch_id, r.line_no"
    records = []
    for row in db.execute(sql, (station_id,)).fetchall():
        record = dict(row)
        record["data"] = json.loads(record["data"])
        records.append(record)
    return records


def collect_rows(station_id, released_only=False):
    return _row_records(get_db(), station_id, released_only=released_only)


def _problems(records, columns):
    """Counterexamples with batch id and line number, ready for display."""
    problems = []
    for record in records:
        data = record["data"]
        missing = [c for c in columns if data.get(c) is None]
        if missing:
            problems.append({
                "kind": "missing",
                "scope": "row",
                "columns": missing,
                "key": None,
                "rows": [{
                    "batch_id": record["batch_id"],
                    "line_no": record["line_no"],
                    "row_id": record["id"],
                }],
            })
    groups = {}
    for record in records:
        if not keys.has_all_values(record["data"], columns):
            continue
        value = keys.key_value(record["data"], columns)
        groups.setdefault(value, []).append(record)
    for value, group in groups.items():
        if len(group) < 2:
            continue
        scope = "batch" if len({r["batch_id"] for r in group}) == 1 else "cross"
        problems.append({
            "kind": "collision",
            "scope": scope,
            "columns": [],
            "key": list(value),
            "rows": [{
                "batch_id": r["batch_id"],
                "line_no": r["line_no"],
                "row_id": r["id"],
            } for r in group],
        })
    return problems


def key_problems(station_id, columns, released_only=False):
    records = collect_rows(station_id, released_only=released_only)
    return _problems(records, columns)


def _gate_problems(batch_id, batch_rows, existing_records, columns):
    """Counterexamples for a batch about to enter under ``columns``.

    ``batch_rows`` is a list of ``(line_no, data)``; ``existing_records`` are
    every other row already stored for this station (in-stock and pending).
    Each row reference carries batch id and line number (and row id when it
    already exists).
    """
    problems = []
    complete = []
    for line_no, data in batch_rows:
        missing = [column for column in columns if data.get(column) is None]
        if missing:
            problems.append({
                "kind": "missing", "scope": "batch", "batch_id": batch_id,
                "columns": missing, "key": None,
                "rows": [{"batch_id": batch_id, "line_no": line_no}],
            })
        else:
            complete.append((line_no, data))

    groups = {}
    for line_no, data in complete:
        groups.setdefault(keys.key_value(data, columns), []).append(line_no)
    for value, lines in groups.items():
        if len(lines) > 1:
            problems.append({
                "kind": "collision", "scope": "batch", "batch_id": batch_id,
                "columns": [], "key": list(value),
                "rows": [{"batch_id": batch_id, "line_no": n} for n in lines],
            })

    existing = {}
    for record in existing_records:
        if keys.has_all_values(record["data"], columns):
            existing.setdefault(
                keys.key_value(record["data"], columns), []
            ).append(record)
    for value, lines in groups.items():
        if value in existing:
            problems.append({
                "kind": "collision", "scope": "cross", "batch_id": batch_id,
                "columns": [], "key": list(value),
                "rows": [{"batch_id": batch_id, "line_no": n} for n in lines] + [
                    {"batch_id": r["batch_id"], "line_no": r["line_no"],
                     "row_id": r["id"]} for r in existing[value]
                ],
            })
    return problems


def describe_problems(problems):
    """Human-readable counterexample lines with batch id and line number."""
    reasons = []
    for problem in problems:
        places = "；".join(
            "批 %s 第 %d 行" % (r["batch_id"], r["line_no"]) for r in problem["rows"]
        )
        if problem["kind"] == "missing":
            reasons.append("缺键值（%s）：%s" % (
                "、".join(problem["columns"]), places))
        else:
            label = "批内撞键" if problem["scope"] == "batch" else "跨批撞键"
            reasons.append("%s（%s）：%s" % (
                label, " | ".join(str(v) for v in problem["key"]), places))
    return reasons


def gate_batch_problems(db, station_id, batch_id, columns=None):
    """Recompute the gate problems for an existing batch (used by the demo).

    Returns ``(problems, reasons, columns)``.  The comparison set is every
    other stored row, i.e. previously committed in-stock *and* pending detail
    rows.
    """
    if columns is None:
        active = active_keyset(station_id)
        columns = active["columns"] if active else []
    if not columns:
        return [], ["尚无生效键，整批待核"], columns
    batch_rows = [
        (r["line_no"], json.loads(r["data"]))
        for r in db.execute(
            "SELECT line_no, data FROM rows WHERE batch_id = ? ORDER BY line_no",
            (batch_id,),).fetchall()
    ]
    existing = [
        record for record in collect_rows(station_id)
        if record["batch_id"] != batch_id
    ]
    problems = _gate_problems(batch_id, batch_rows, existing, columns)
    return problems, describe_problems(problems), columns


def gate_batch_reasons(db, station_id, batch_id, columns=None):
    _problems, reasons, _columns = gate_batch_problems(db, station_id, batch_id, columns)
    return reasons


def _duplicate_batch_error(batch_id, exc):
    """Translate a race-loser constraint failure into the friendly rule error."""
    message = str(exc)
    if "UNIQUE constraint failed: batches.id" in message or "batches.id" in message:
        return ValueError("批号已存在：" + batch_id)
    return ValueError(
        "收批写入失败，本次批次、明细与收批记录已一并撤回：%s；"
        "请处理后用原批号 %s 重新上传。" % (message, batch_id))


def import_batch(station_id, filename, batch_id, cells, note=""):
    """Store one CSV batch and gate it as a whole under the active key.

    The existence check, effective-key read, dedup against every committed
    in-stock/pending row and all inserts happen inside one
    ``BEGIN IMMEDIATE`` transaction (see :func:`immediate_write`).  Two
    concurrent receipts therefore linearize: the first committer's rows are
    counted by the second's dedup, and a duplicate batch id is rejected with
    "批号已存在" instead of leaking an IntegrityError.  Any failure rolls the
    batch, its rows and the receipt event back together, leaving the batch id
    free for re-upload.
    """
    db = get_db()
    station = get_station(station_id)
    if station is None:
        raise ValueError("站点不存在")
    batch_id = (batch_id or "").strip() or "B-" + uuid.uuid4().hex[:10]
    if not cells:
        raise ValueError("CSV 没有数据行")

    normalized = [keys.normalize_row(station["headers"], raw) for raw in cells]

    try:
        with immediate_write(db) as tx:
            # Serialized inside the write lock: a concurrent receipt with the
            # same explicit batch id has either committed (visible here) or
            # has not started its transaction yet.
            if tx.execute(
                "SELECT 1 FROM batches WHERE id = ?", (batch_id,)
            ).fetchone() is not None:
                raise ValueError("批号已存在：" + batch_id)

            # Read the *currently effective* key only after taking the write
            # lock.  If a key switch committed first, this receipt is judged
            # under the new key rather than the one that was active when the
            # upload was parsed.
            active = active_keyset(station_id)
            if active is None:
                problems = []
                reasons = ["尚无生效键，整批待核"]
            else:
                batch_rows = [(2 + i, row) for i, row in enumerate(normalized)]
                # Every previously committed row counts: in-stock and pending
                # alike (a pending twin must keep the new batch on hold too).
                existing = collect_rows(station_id)
                problems = _gate_problems(
                    batch_id, batch_rows, existing, active["columns"])
                reasons = describe_problems(problems)
            status = "pending" if reasons else "released"

            tx.execute(
                "INSERT INTO batches (id, station_id, filename, note, status, "
                "conflicts, received_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (batch_id, station_id, filename, "；".join(reasons), status,
                 json.dumps(problems, ensure_ascii=False), now()),
            )
            for index, row in enumerate(normalized):
                tx.execute(
                    "INSERT INTO rows (batch_id, line_no, data) VALUES (?, ?, ?)",
                    (batch_id, 2 + index, json.dumps(row, ensure_ascii=False)),
                )
            log(tx, station_id, "import",
                "导入批 %s（%s），%s" % (batch_id, filename,
                                        "已入仓" if status == "released" else "整批待核"),
                {"batch_id": batch_id, "status": status, "reasons": reasons,
                 "problems": problems})
    except sqlite3.IntegrityError as exc:
        # Defence in depth for cross-process races that the pre-check could
        # not win; the transaction context already rolled everything back.
        raise _duplicate_batch_error(batch_id, exc) from exc
    except sqlite3.Error as exc:
        raise ValueError(
            "收批写入失败，本次批次、明细与收批记录已一并撤回：%s；"
            "请处理后用原批号 %s 重新上传。" % (exc, batch_id)) from exc

    return {"batch_id": batch_id, "status": status, "reasons": reasons,
            "problems": problems, "rows": len(normalized)}


def list_batches(station_id):
    db = get_db()
    batches = []
    for row in db.execute(
        "SELECT * FROM batches WHERE station_id = ? ORDER BY received_at, id",
        (station_id,),
    ).fetchall():
        batch = dict(row)
        batch["row_count"] = db.execute(
            "SELECT COUNT(*) FROM rows WHERE batch_id = ?", (batch["id"],)
        ).fetchone()[0]
        try:
            batch["conflict_problems"] = json.loads(batch.get("conflicts") or "[]")
        except (ValueError, TypeError):
            batch["conflict_problems"] = []
        batches.append(batch)
    return batches


# ---------------------------------------------------------------- keysets

def _keyset(row):
    if row is None:
        return None
    keyset = dict(row)
    keyset["columns"] = json.loads(keyset["columns"])
    return keyset


def list_keysets(station_id):
    db = get_db()
    return [
        _keyset(row) for row in db.execute(
            "SELECT * FROM keysets WHERE station_id = ? ORDER BY id DESC",
            (station_id,),
        ).fetchall()
    ]


def get_keyset(keyset_id):
    db = get_db()
    return _keyset(db.execute(
        "SELECT * FROM keysets WHERE id = ?", (keyset_id,)
    ).fetchone())


def active_keyset(station_id):
    db = get_db()
    return _keyset(db.execute(
        "SELECT * FROM keysets WHERE station_id = ? AND status = 'active'",
        (station_id,),
    ).fetchone())


def proposed_keyset(station_id):
    db = get_db()
    return _keyset(db.execute(
        "SELECT * FROM keysets WHERE station_id = ? AND status = 'proposed'",
        (station_id,),
    ).fetchone())


def propose_key(station_id, columns, note=""):
    db = get_db()
    station = get_station(station_id)
    if station is None:
        raise ValueError("站点不存在")
    columns = keys.candidate_columns(station["headers"], columns)
    if not columns:
        raise ValueError("至少选择一列")
    if len(columns) > MAX_KEY_COLUMNS:
        raise ValueError("最多选择 %d 列" % MAX_KEY_COLUMNS)
    if len(columns) != len(set(columns)):
        raise ValueError("所选列不能重复")
    try:
        with immediate_write(db):
            old = proposed_keyset(station_id)
            if old is not None:
                db.execute("DELETE FROM keysets WHERE id = ?", (old["id"],))
            cur = db.execute(
                "INSERT INTO keysets (station_id, columns, status, note, created_at) "
                "VALUES (?, ?, 'proposed', ?, ?)",
                (station_id, json.dumps(columns, ensure_ascii=False), note, now()),
            )
            log(db, station_id, "propose",
                "提出候选键：" + "、".join(columns),
                {"keyset_id": cur.lastrowid, "columns": columns})
            return cur.lastrowid
    except sqlite3.IntegrityError as exc:
        raise ValueError("候选键登记冲突（可能已有候选键）：%s" % exc) from exc


def cancel_proposal(station_id):
    db = get_db()
    proposed = proposed_keyset(station_id)
    if proposed is None:
        raise ValueError("没有待切换的候选键")
    db.execute("DELETE FROM keysets WHERE id = ?", (proposed["id"],))
    log(db, station_id, "cancel",
        "撤销候选键：" + "、".join(proposed["columns"]),
        {"keyset_id": proposed["id"]})
    db.commit()
    return proposed


def activate_proposal(station_id):
    """Validate the proposal over in-stock + pending rows, then switch.

    The whole validation and switch is one serialized transaction: on any
    failure the old key and the released supply scope stay exactly as they
    were.  Taking ``BEGIN IMMEDIATE`` (and the process write lock shared with
    receipt) also makes a key switch linearize against concurrent uploads:
    an upload that commits first is included in the validation; a switch
    that commits first is the key the next receipt reads.
    """
    db = get_db()
    try:
        with immediate_write(db):
            proposed = proposed_keyset(station_id)
            if proposed is None:
                raise ValueError("没有待切换的候选键")
            columns = proposed["columns"]
            all_records = collect_rows(station_id)
            problems = _problems(all_records, columns)
            if problems:
                detail = {"keyset_id": proposed["id"], "columns": columns,
                          "problems": problems}
                log(db, station_id, "activate_failed",
                    "候选键验数未通过，沿用原键与供数范围：" + "、".join(columns), detail)
                return {"ok": False, "columns": columns, "problems": problems,
                        "pending_released": 0}

            active = active_keyset(station_id)
            pending_batches = [b for b in list_batches(station_id)
                               if b["status"] == "pending"]
            if active is not None:
                db.execute(
                    "UPDATE keysets SET status = 'retired', retired_at = ? WHERE id = ?",
                    (now(), active["id"]),
                )
            db.execute(
                "UPDATE keysets SET status = 'active', activated_at = ? WHERE id = ?",
                (now(), proposed["id"]),
            )
            for batch in pending_batches:
                db.execute("UPDATE batches SET status = 'released' WHERE id = ?",
                           (batch["id"],))
            detail = {
                "keyset_id": proposed["id"],
                "columns": columns,
                "old_keyset_id": active["id"] if active else None,
                "old_columns": active["columns"] if active else [],
                "released_batches": [b["id"] for b in pending_batches],
            }
            log(db, station_id, "activate",
                "切换生效键为 %s，放行 %d 个待核批" % (
                    "、".join(columns), len(pending_batches)), detail)
            return {"ok": True, "columns": columns, "problems": [],
                    "pending_released": len(pending_batches),
                    "old_columns": active["columns"] if active else []}
    except sqlite3.IntegrityError as exc:
        # Concurrent activation/proposal races on the partial unique indexes.
        raise ValueError("候选键切换冲突（可能已被另一请求切换）：%s" % exc) from exc


def revalidate(station_id, include_pending=False):
    """Re-check the active key over the supply scope; failures change nothing."""
    db = get_db()
    active = active_keyset(station_id)
    if active is None:
        raise ValueError("尚无生效键")
    released_only = not include_pending
    problems = key_problems(station_id, active["columns"], released_only=released_only)
    scope = "在库行" if released_only else "在库行+待核行"
    if problems:
        log(db, station_id, "revalidate_failed",
            "复验未通过（%s），沿用原键与供数范围" % scope,
            {"keyset_id": active["id"], "columns": active["columns"],
             "problems": problems})
        db.commit()
        return {"ok": False, "columns": active["columns"], "problems": problems,
                "scope": scope}
    log(db, station_id, "revalidate_ok", "复验通过（%s）" % scope,
        {"keyset_id": active["id"], "columns": active["columns"]})
    db.commit()
    return {"ok": True, "columns": active["columns"], "problems": [], "scope": scope}


# ---------------------------------------------------------------- queries

def find_rows_by_key(station_id, keyset_id, values, include_pending=False):
    """Look up original rows with a key set (active or retired)."""
    db = get_db()
    keyset = get_keyset(keyset_id)
    if keyset is None or keyset["station_id"] != station_id:
        raise ValueError("键组不属于该站点")
    columns = keyset["columns"]
    wanted = []
    for column in columns:
        raw = values.get(column)
        value = keys.normalize_value(raw)
        if value is None:
            raise ValueError("查询键缺少列值：" + column)
        wanted.append(value)
    records = collect_rows(station_id, released_only=not include_pending)
    matches = [
        record for record in records
        if keys.key_value(record["data"], columns) == tuple(wanted)
    ]
    return matches, keyset


def edit_row(station_id, row_id, column, value):
    """Change one cell (used to demonstrate revalidation after data changes)."""
    db = get_db()
    record = db.execute(
        "SELECT r.*, b.station_id, b.status FROM rows r "
        "JOIN batches b ON b.id = r.batch_id WHERE r.id = ?", (row_id,)
    ).fetchone()
    if record is None or record["station_id"] != station_id:
        raise ValueError("行不存在或不属于该站点")
    station = get_station(record["station_id"])
    if column not in station["headers"]:
        raise ValueError("列不属于该表头")
    data = json.loads(record["data"])
    data[column] = keys.normalize_value(value)
    db.execute("UPDATE rows SET data = ? WHERE id = ?",
               (json.dumps(data, ensure_ascii=False), row_id))
    log(db, station["id"], "edit",
        "修改行 %s 第 %d 行 %s → %s" % (
            record["batch_id"], record["line_no"], column,
            data[column] if data[column] is not None else "（空）"),
        {"row_id": row_id, "column": column, "value": data[column]})
    db.commit()


def search_minimal_keys(station_id):
    """Find every minimal key over in-stock + pending complete rows."""
    records = collect_rows(station_id)
    station = get_station(station_id)
    rows = [r["data"] for r in records]
    complete_columns = [
        column for column in station["headers"]
        if rows and all(row.get(column) is not None for row in rows)
    ]
    limited = False
    if len(complete_columns) > 18:
        complete_columns = complete_columns[:18]
        limited = True
    found = keys.minimal_keys(rows, complete_columns, max_columns=MAX_KEY_COLUMNS)
    return {
        "results": [list(combo) for combo in found],
        "candidates": station["headers"],
        "complete_columns": complete_columns,
        "limited": limited,
        "row_count": len(rows),
    }


def list_events(station_id, limit=40):
    db = get_db()
    return [
        dict(row) for row in db.execute(
            "SELECT * FROM events WHERE station_id = ? ORDER BY id DESC LIMIT ?",
            (station_id, limit),
        ).fetchall()
    ]


# ---------------------------------------------------------------- demo seed

DEMO_HEADERS = ["路线名称", "起点桩号", "终点桩号", "验收日期",
                "施工单位", "检查人", "备注"]
DEMO_ROWS = {
    # The first key (route + start + date) is minimal but the second
    # (route + start + end) collapses same route/start pairs and splits the
    # date duplicates, so it is a genuinely different minimal key.
    "A": [
        ["京港澳", "K0+000", "K1+500", "2026-03-01", "一标", "张", ""],
        ["京港澳", "K1+000", "K1+500", "2026-03-02", "一标", "张", ""],
        ["京港澳", "K0+000", "K2+000", "2026-03-03", "一标", "王", ""],
        ["京港澳", "K1+000", "K2+000", "2026-03-04", "一标", "赵", ""],
        ["沪昆", "K0+000", "K1+500", "2026-03-01", "二标", "周", ""],
    ],
    # Cross-batch collision with A line 2 under the first key; the end
    # section differs so the second key separates it.
    "X": [
        ["京港澳", "K0+000", "K3+000", "2026-03-01", "三标", "张", "复测"],
        ["京港澳", "K5+000", "K5+500", "2026-03-07", "三标", "吴", ""],
    ],
    # Intra-batch collision under the first key; the end sections differ.
    "Y": [
        ["沪昆", "K2+000", "K2+500", "2026-03-05", "二标", "冯", ""],
        ["沪昆", "K2+000", "K2+400", "2026-03-05", "二标", "冯", "复查"],
    ],
    # Missing first-key value (验收日期 blank) but the section is complete.
    "Z": [
        ["京港澳", "K4+000", "K4+500", "", "三标", "郑", "待补日期"],
    ],
}
DEMO_FIRST_KEY = ["路线名称", "起点桩号", "验收日期"]
DEMO_SECOND_KEY = ["路线名称", "起点桩号", "终点桩号"]


def seed_demo(db):
    station_id = create_station("示例站·道路验收", DEMO_HEADERS)
    db.execute(
        "INSERT INTO keysets (station_id, columns, status, note, created_at, activated_at) "
        "VALUES (?, ?, 'active', ?, ?, ?)",
        (station_id, json.dumps(DEMO_FIRST_KEY, ensure_ascii=False),
         "第一版生效键（示例）", now(), now()),
    )
    order = [
        ("DEMO-A", "demo_已入库.csv", "A"),
        ("DEMO-X", "demo_跨批撞键.csv", "X"),
        ("DEMO-Y", "demo_批内撞键.csv", "Y"),
        ("DEMO-Z", "demo_缺键值.csv", "Z"),
    ]
    for batch_id, filename, marker in order:
        status = "released" if marker == "A" else "pending"
        db.execute(
            "INSERT INTO batches (id, station_id, filename, note, status, received_at) "
            "VALUES (?, ?, ?, '', ?, ?)",
            (batch_id, station_id, filename, status, now()),
        )
        for index, raw in enumerate(DEMO_ROWS[marker]):
            row = keys.normalize_row(DEMO_HEADERS, raw)
            db.execute(
                "INSERT INTO rows (batch_id, line_no, data) VALUES (?, ?, ?)",
                (batch_id, 2 + index, json.dumps(row, ensure_ascii=False)),
            )
    # Gate each pending demo batch through the same import rules so the
    # counterexample notes and structured conflict markers on the page match
    # real behaviour.
    for batch_id, _filename, _marker in order[1:]:
        problems, reasons, _columns = gate_batch_problems(db, station_id, batch_id)
        db.execute(
            "UPDATE batches SET note = ?, conflicts = ? WHERE id = ?",
            ("；".join(reasons), json.dumps(problems, ensure_ascii=False), batch_id),
        )
    log(db, station_id, "seed",
        "示例数据已载入：在库批 DEMO-A，跨批撞键批 DEMO-X，"
        "批内撞键批 DEMO-Y，缺键值批 DEMO-Z")
