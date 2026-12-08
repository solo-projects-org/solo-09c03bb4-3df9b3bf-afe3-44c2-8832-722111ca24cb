"""Regression tests for concurrent batch receipt and key-switch races.

These tests pin down the fixes for the reported incident:

* two concurrent uploads carrying the same effective key value must not both
  be released -- the first committed batch counts as in-stock and the second
  is held pending with the conflicting batch id / line number;
* one batch id is accepted only once; a concurrent duplicate gets a clean
  "批号已存在" ValueError even when the row details do not collide;
* a failed write rolls back batch + rows + receipt event together and the
  same batch id can be re-uploaded;
* a key switch committed before receipt governs the new batch under the new
  key, and mixed upload/switch concurrency always ends in a linearizable
  state where released rows satisfy the active key.
"""

import io
import os
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from roadkey.app import create_app
from roadkey import db as dbmod


@pytest.fixture()
def app(tmp_path):
    database = str(tmp_path / "concurrency.sqlite3")
    application = create_app({
        "TESTING": True,
        "DATABASE": database,
        "SECRET_KEY": "test",
        "SEED_DEMO": True,
    })
    yield application


@pytest.fixture()
def client(app):
    return app.test_client()


CSV_HEADERS = "路线名称,起点桩号,终点桩号,验收日期,施工单位,检查人,备注"


def test_concurrent_same_key_distinct_batches_only_one_released(app):
    """The original incident: identical active key, two concurrent batches."""
    barrier = threading.Barrier(2, timeout=15)
    outcomes = []
    results_lock = threading.Lock()

    def worker(batch_id, end_stake):
        with app.app_context():
            barrier.wait()
            row = ["成渝高速", "K0+000", end_stake, "2026-12-08",
                   "并发标", "测", ""]
            try:
                result = dbmod.import_batch(1, batch_id + ".csv", batch_id, [row])
                with results_lock:
                    outcomes.append((batch_id, result["status"], result["reasons"]))
            except Exception as exc:  # noqa: BLE001 - record and fail below
                with results_lock:
                    outcomes.append((batch_id, "ERROR", repr(exc)))

    threads = [
        threading.Thread(target=worker, args=("CONC-KEY-A", "K1+000")),
        threading.Thread(target=worker, args=("CONC-KEY-B", "K2+000")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
        assert not thread.is_alive()

    assert len(outcomes) == 2
    assert all(status != "ERROR" for _bid, status, _reasons in outcomes), outcomes
    by_id = {bid: (status, reasons) for bid, status, reasons in outcomes}
    statuses = {bid: status for bid, (status, _r) in by_id.items()}
    assert sorted(statuses.values()) == ["pending", "released"], outcomes

    winner = next(bid for bid, status in statuses.items() if status == "released")
    loser = next(bid for bid, status in statuses.items() if status == "pending")
    loser_reasons = by_id[loser][1]
    assert any("跨批撞键" in reason for reason in loser_reasons)
    assert any(winner in reason and "第 2 行" in reason for reason in loser_reasons), \
        loser_reasons

    with app.app_context():
        active = dbmod.active_keyset(1)
        # Querying in-stock rows by the effective key returns exactly the
        # one winning row -- the duplicate-two-rows symptom is gone.
        released_matches, _ = dbmod.find_rows_by_key(
            1, active["id"],
            {"路线名称": "成渝高速", "起点桩号": "K0+000", "验收日期": "2026-12-08"},
            include_pending=False,
        )
        assert [(r["batch_id"], r["status"]) for r in released_matches] == \
            [(winner, "released")]
        all_matches, _ = dbmod.find_rows_by_key(
            1, active["id"],
            {"路线名称": "成渝高速", "起点桩号": "K0+000", "验收日期": "2026-12-08"},
            include_pending=True,
        )
        assert {r["batch_id"] for r in all_matches} == {winner, loser}
        # Structured conflict data is stored on the held batch for the page.
        loser_batch = next(b for b in dbmod.list_batches(1) if b["id"] == loser)
        assert loser_batch["conflict_problems"]
        locs = [(r["batch_id"], r["line_no"])
                 for p in loser_batch["conflict_problems"] for r in p["rows"]]
        assert (loser, 2) in locs and (winner, 2) in locs


def test_concurrent_same_batch_id_only_first_accepted(app):
    """Same explicit batch id raced: one wins, the other gets a friendly error."""
    barrier = threading.Barrier(2, timeout=15)
    outcomes = []
    results_lock = threading.Lock()

    def worker(tag, route, start, date):
        with app.app_context():
            barrier.wait()
            row = [route, start, "K9+999", date, "同批号标", tag, ""]
            try:
                result = dbmod.import_batch(1, tag + ".csv", "CONC-SAME-ID", [row])
                with results_lock:
                    outcomes.append((tag, "OK", result["status"]))
            except ValueError as exc:
                with results_lock:
                    outcomes.append((tag, "VALUE_ERROR", str(exc)))
            except Exception as exc:  # noqa: BLE001
                with results_lock:
                    outcomes.append((tag, type(exc).__name__, str(exc)))

    # The two payloads do NOT share any key value, so the rejection is purely
    # the batch-id rule ("even if details do not collide").
    threads = [
        threading.Thread(target=worker, args=("DUP1", "成渝高速", "K5+000", "2026-12-08")),
        threading.Thread(target=worker, args=("DUP2", "川藏公路", "K6+000", "2026-12-09")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
        assert not thread.is_alive()

    ok = [o for o in outcomes if o[1] == "OK"]
    rejected = [o for o in outcomes if o[1] == "VALUE_ERROR"]
    assert len(ok) == 1, outcomes
    assert len(rejected) == 1, outcomes
    assert "批号已存在：CONC-SAME-ID" in rejected[0][2], outcomes

    with app.app_context():
        db = dbmod.get_db()
        count = db.execute(
            "SELECT COUNT(*) FROM batches WHERE id = 'CONC-SAME-ID'").fetchone()[0]
        assert count == 1
        row_count = db.execute(
            "SELECT COUNT(*) FROM rows WHERE batch_id = 'CONC-SAME-ID'").fetchone()[0]
        assert row_count == 1
        # The stored copy is the winner's; a later ordinary re-upload with
        # the same id is still refused because the batch really exists.
        with pytest.raises(ValueError, match="批号已存在"):
            dbmod.import_batch(
                1, "again.csv", "CONC-SAME-ID",
                [["京沪高速", "K1+000", "K1+500", "2026-12-10", "标", "测", ""]])


def test_failed_write_rolls_back_batch_rows_and_event_and_allows_reupload(app):
    """A failure while writing the receipt event rolls the whole attempt back."""
    with app.app_context():
        db = dbmod.get_db()
        # Real SQL failure on the receipt-event insert, mid-transaction.
        db.execute(
            "CREATE TRIGGER fail_import_event BEFORE INSERT ON events "
            "BEGIN SELECT RAISE(ABORT, 'simulated receipt write failure'); END")
        db.commit()

        with pytest.raises(ValueError, match="已一并撤回|写入失败"):
            dbmod.import_batch(
                1, "boom.csv", "ROLLBACK-1",
                [["成渝高速", "K8+000", "K8+500", "2026-12-08", "回滚标", "测", ""]])

        assert db.execute(
            "SELECT COUNT(*) FROM batches WHERE id = 'ROLLBACK-1'").fetchone()[0] == 0
        assert db.execute(
            "SELECT COUNT(*) FROM rows WHERE batch_id = 'ROLLBACK-1'").fetchone()[0] == 0
        assert db.execute(
            "SELECT COUNT(*) FROM events WHERE message LIKE '%ROLLBACK-1%'"
        ).fetchone()[0] == 0

        db.execute("DROP TRIGGER fail_import_event")
        db.commit()

        # The original batch id is free again and the re-upload is accepted.
        result = dbmod.import_batch(
            1, "retry.csv", "ROLLBACK-1",
            [["成渝高速", "K8+000", "K8+500", "2026-12-08", "回滚标", "测", ""]])
        assert result["status"] == "released"
        assert db.execute(
            "SELECT COUNT(*) FROM batches WHERE id = 'ROLLBACK-1'").fetchone()[0] == 1
        assert db.execute(
            "SELECT COUNT(*) FROM rows WHERE batch_id = 'ROLLBACK-1'").fetchone()[0] == 1
        assert db.execute(
            "SELECT COUNT(*) FROM events WHERE message LIKE '%ROLLBACK-1%' AND kind='import'"
        ).fetchone()[0] == 1


def test_upload_after_key_switch_is_judged_by_new_key(app):
    """Switch commits first: a row clean under the old key collides under K2."""
    with app.app_context():
        dbmod.propose_key(1, dbmod.DEMO_SECOND_KEY)
        activated = dbmod.activate_proposal(1)
        assert activated["ok"] is True
        assert dbmod.active_keyset(1)["columns"] == dbmod.DEMO_SECOND_KEY

        # Same route+start+end as seeded DEMO-A line 2, but a fresh date:
        # unique under the OLD key (route+start+date), colliding under the
        # NEW effective key (route+start+end).
        result = dbmod.import_batch(
            1, "after-switch.csv", "SWITCH-AFTER-1",
            [["京港澳", "K0+000", "K1+500", "2026-09-09", "十一标", "何", "换键后收批"]])
        assert result["status"] == "pending"
        assert any("跨批撞键" in r for r in result["reasons"])
        assert any("DEMO-A" in r and "第 2 行" in r for r in result["reasons"])

        active = dbmod.active_keyset(1)
        released, _ = dbmod.find_rows_by_key(
            1, active["id"],
            {"路线名称": "京港澳", "起点桩号": "K0+000", "终点桩号": "K1+500"},
            include_pending=False,
        )
        # Receipt verification still queries in-stock rows by the effective
        # key and the held new row is not in the supply scope.
        assert [(r["batch_id"], r["status"]) for r in released] == \
            [("DEMO-A", "released")]
        with_pending, _ = dbmod.find_rows_by_key(
            1, active["id"],
            {"路线名称": "京港澳", "起点桩号": "K0+000", "终点桩号": "K1+500"},
            include_pending=True,
        )
        assert {r["batch_id"] for r in with_pending} == {"DEMO-A", "SWITCH-AFTER-1"}


def test_concurrent_uploads_vs_key_switch_are_linearizable(app):
    """Mixed race: one key switch against eight colliding-under-K2 uploads.

    Every upload row is distinct under the old key (unique September dates)
    but shares the new key value of DEMO-A line 2.  Because receipt and
    activation are serialized transactions, the end state must be one of two
    consistent outcomes:
      * switch wins the lock first -> K2 active, all uploads held pending;
      * an upload commits first -> K2 validation fails on that collision,
        old key stays active and all uploads are released under K1.
    In both cases released rows are free of active-key problems.
    """
    with app.app_context():
        dbmod.propose_key(1, dbmod.DEMO_SECOND_KEY)

    barrier = threading.Barrier(9, timeout=20)
    outcomes = []
    lock = threading.Lock()

    def record(entry):
        with lock:
            outcomes.append(entry)

    def activator():
        with app.app_context():
            barrier.wait()
            try:
                result = dbmod.activate_proposal(1)
                record(("activate", result["ok"], result.get("pending_released")))
            except Exception as exc:  # noqa: BLE001
                record(("activate", "ERROR", repr(exc)))

    def importer(index):
        with app.app_context():
            barrier.wait()
            row = ["京港澳", "K0+000", "K1+500", "2026-09-%02d" % index,
                   "竞态标", "测", ""]
            try:
                result = dbmod.import_batch(
                    1, "sw-%d.csv" % index, "SW-RACE-%d" % index, [row])
                record(("SW-RACE-%d" % index, result["status"], result["reasons"]))
            except Exception as exc:  # noqa: BLE001
                record(("SW-RACE-%d" % index, "ERROR", repr(exc)))

    threads = [threading.Thread(target=activator)]
    threads += [threading.Thread(target=importer, args=(i,)) for i in range(1, 9)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
        assert not thread.is_alive()

    assert len(outcomes) == 9, outcomes
    assert all(kind != "ERROR" for _bid, kind, _extra in outcomes), outcomes

    with app.app_context():
        active_columns = dbmod.active_keyset(1)["columns"]
        activate_outcome = next(o for o in outcomes if o[0] == "activate")
        sw_outcomes = {o[0]: (o[1], o[2]) for o in outcomes if o[0].startswith("SW-RACE-")}

        if active_columns == dbmod.DEMO_SECOND_KEY:
            assert activate_outcome[1] is True
            assert all(s == "pending" for s, _reasons in sw_outcomes.values()), \
                sw_outcomes
            for bid, (_status, reasons) in sw_outcomes.items():
                assert any("DEMO-A" in r and "第 2 行" in r for r in reasons), (bid, reasons)
        else:
            assert active_columns == dbmod.DEMO_FIRST_KEY
            assert activate_outcome[1] is False
            assert all(s == "released" for s, _reasons in sw_outcomes.values()), \
                sw_outcomes

        # The supply scope (released rows) always satisfies the active key.
        problems = dbmod.key_problems(1, active_columns, released_only=True)
        assert problems == [], [(p["kind"], p["key"], p["rows"]) for p in problems]


def test_station_page_renders_conflict_batch_and_line_markers(client):
    csv_bytes = (CSV_HEADERS + "\n"
                 "京港澳,K0+000,K9+999,2026-03-01,五标,孙,重复\n").encode("utf-8")
    response = client.post(
        "/station/1/import",
        data={"batch_id": "MARK-CONFLICT",
              "file": (io.BytesIO(csv_bytes), "mark.csv")},
        content_type="multipart/form-data",
        follow_redirects=True,
    )
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "收批冲突明细" in html
    assert "MARK-CONFLICT" in html
    assert "DEMO-A" in html
    assert "conflict-loc" in html
    assert "第 <b>2</b> 行" in html
    # The flash summary also carries the conflicting locations.
    assert "跨批撞键" in html


def test_http_duplicate_batch_id_shows_exists_message(client):
    def payload(route, start, date):
        row = "%s,%s,K9+999,%s,HTTP标,甲,\n" % (route, start, date)
        return {"batch_id": "HTTP-SAME-ID",
                "file": (io.BytesIO((CSV_HEADERS + "\n" + row).encode("utf-8")),
                         "upload.csv")}

    first = client.post(
        "/station/1/import", data=payload("成渝高速", "K6+000", "2026-12-08"),
        content_type="multipart/form-data")
    assert first.status_code == 302

    # Different key values entirely; the batch-id rule still rejects it.
    second = client.post(
        "/station/1/import", data=payload("川藏公路", "K7+000", "2026-12-09"),
        content_type="multipart/form-data", follow_redirects=True)
    html = second.get_data(as_text=True)
    assert "批号已存在：HTTP-SAME-ID" in html
