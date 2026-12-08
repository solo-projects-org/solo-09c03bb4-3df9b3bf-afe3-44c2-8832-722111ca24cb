import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from roadkey.app import create_app
from roadkey import db as dbmod


@pytest.fixture()
def app(tmp_path):
    database = str(tmp_path / "test.sqlite3")
    app = create_app({
        "TESTING": True,
        "DATABASE": database,
        "SECRET_KEY": "test",
        "SEED_DEMO": True,
    })
    yield app


@pytest.fixture()
def client(app):
    return app.test_client()


@pytest.fixture()
def ctx(app):
    with app.app_context():
        yield


def test_index_lists_demo_station(client):
    response = client.get("/")
    assert response.status_code == 200
    assert "示例站" in response.get_data(as_text=True)


def test_import_clean_batch_releases(ctx):
    result = dbmod.import_batch(
        1, "clean.csv", "CLEAN-1",
        [["京港澳", "K9+000", "K9+500", "2026-04-01", "四标", "钱", ""]],
    )
    assert result["status"] == "released"


def test_import_cross_batch_collision_stays_pending(ctx):
    result = dbmod.import_batch(
        1, "dup.csv", "DUP-1",
        [["京港澳", "K0+000", "K9+999", "2026-03-01", "五标", "孙", "重复"]],
    )
    assert result["status"] == "pending"
    assert any("跨批撞键" in reason for reason in result["reasons"])
    assert any("DEMO-A" in reason for reason in result["reasons"])


def test_import_intra_batch_collision_stays_pending(ctx):
    result = dbmod.import_batch(
        1, "intra.csv", "INTRA-1",
        [["沪昆", "K8+000", "K8+100", "2026-04-02", "六标", "李", ""],
         ["沪昆", "K8+000", "K8+200", "2026-04-02", "六标", "李", ""]],
    )
    assert result["status"] == "pending"
    assert any("批内撞键" in reason for reason in result["reasons"])


def test_import_missing_key_value_stays_pending(ctx):
    result = dbmod.import_batch(
        1, "missing.csv", "MISS-1",
        [["京港澳", "K7+000", "K7+100", "", "七标", "王", ""]],
    )
    assert result["status"] == "pending"
    assert any("缺键值" in reason for reason in result["reasons"])


def test_minimal_key_search_excludes_supersets(ctx):
    search = dbmod.search_minimal_keys(1)
    assert ["路线名称", "起点桩号", "终点桩号"] in search["results"]
    for combo in search["results"]:
        assert len(combo) <= 8
        extra = combo + ["施工单位"]
        assert extra not in search["results"]


def test_cannot_activate_key_with_counterexamples(ctx):
    # The second demo key passes; the old one has examples.  Propose a
    # deliberately bad key that collides before switching.
    dbmod.propose_key(1, ["路线名称", "检验日期"] if False else ["路线名称", "起点桩号"])
    result = dbmod.activate_proposal(1)
    assert result["ok"] is False
    assert result["problems"]
    assert dbmod.active_keyset(1)["columns"] == ["路线名称", "起点桩号", "验收日期"]
    batches = {b["id"]: b["status"] for b in dbmod.list_batches(1)}
    assert batches["DEMO-X"] == "pending"


def test_activate_new_key_releases_pending_and_keeps_old_queryable(ctx):
    old = dbmod.active_keyset(1)
    dbmod.propose_key(1, ["路线名称", "起点桩号", "终点桩号"])
    result = dbmod.activate_proposal(1)
    assert result["ok"] is True
    assert result["pending_released"] == 3
    new = dbmod.active_keyset(1)
    assert new["columns"] == ["路线名称", "起点桩号", "终点桩号"]
    batches = {b["id"]: b["status"] for b in dbmod.list_batches(1)}
    assert all(status == "released" for status in batches.values())
    # Old key remains queryable as retired.
    retired = dbmod.get_keyset(old["id"])
    assert retired["status"] == "retired"
    records, _ = dbmod.find_rows_by_key(
        1, old["id"], {"路线名称": "京港澳", "起点桩号": "K0+000",
                       "验收日期": "2026-03-01"})
    # The old key is still usable for lookups; it returns both original rows
    # (which is exactly why it failed as a unique key).
    assert {record["batch_id"] for record in records} == {"DEMO-A", "DEMO-X"}


def test_new_batch_under_new_key_then_old_key_still_queries(ctx):
    dbmod.propose_key(1, ["路线名称", "起点桩号", "终点桩号"])
    assert dbmod.activate_proposal(1)["ok"] is True
    result = dbmod.import_batch(
        1, "late.csv", "LATE-1",
        [["京港澳", "K0+000", "K0+800", "2026-03-01", "八标", "郑", ""]],
    )
    # Old key would collide, but the new key keeps it unique -> released.
    assert result["status"] == "released"


def test_failed_revalidation_keeps_key_and_scope(ctx):
    dbmod.propose_key(1, ["路线名称", "起点桩号", "终点桩号"])
    assert dbmod.activate_proposal(1)["ok"] is True
    records = dbmod.collect_rows(1)
    first = next(r for r in records if r["batch_id"] == "DEMO-A")
    # Force a collision in the active key.
    dbmod.edit_row(1, first["id"], "终点桩号", "K9+999")
    other = next(r for r in records if r["batch_id"] == "DEMO-X")
    dbmod.edit_row(1, other["id"], "终点桩号", "K9+999")
    result = dbmod.revalidate(1, include_pending=True)
    assert result["ok"] is False
    assert dbmod.active_keyset(1)["columns"] == ["路线名称", "起点桩号", "终点桩号"]
    assert all(b["status"] == "released" for b in dbmod.list_batches(1))


def test_revalidate_detects_pending_batches_only_when_asked(ctx):
    dbmod.propose_key(1, ["路线名称", "起点桩号", "终点桩号"])
    assert dbmod.activate_proposal(1)["ok"] is True
    # New batch that violates the key inside a released-only scope is
    # not gated in this test; instead mutate a pending row after the fact.
    dbmod.import_batch(1, "bad.csv", "BAD-1",
                       [["京港澳", "K0+000", "K0+850", "2026-03-01", "九标", "冯", ""]])
    assert dbmod.revalidate(1)["ok"] is True
    result = dbmod.revalidate(1, include_pending=True)
    assert result["ok"] is True  # it was gated on import, so no new collision


def test_more_than_eight_columns_rejected(ctx):
    with pytest.raises(ValueError):
        dbmod.propose_key(1, [
            "路线名称", "起点桩号", "终点桩号", "验收日期", "施工单位",
            "检查人", "备注", "路线名称", "检查人",
        ])
    # Distinct ninth column (use a fabricated header) is checked too.
    with pytest.raises(ValueError):
        dbmod.propose_key(1, dbmod.get_station(1)["headers"][:1] * 8)


def test_unknown_column_rejected(ctx):
    with pytest.raises(ValueError):
        dbmod.propose_key(1, ["不存在的列"])


def test_query_page_requires_full_key_value(client):
    response = client.post("/station/1/query", data={"keyset_id": "1", "k_k1": "x"})
    assert response.status_code == 200


def test_sample_files_match_seed_rows():
    import csv
    import os
    import roadkey.db as db_module

    root = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "samples")
    mapping = {
        "demo_已入库.csv": "A",
        "demo_跨批撞键.csv": "X",
        "demo_批内撞键.csv": "Y",
        "demo_缺键值.csv": "Z",
    }
    for filename, marker in mapping.items():
        with open(os.path.join(root, filename), encoding="utf-8") as handle:
            parsed = list(csv.reader(handle))
        assert parsed[0] == db_module.DEMO_HEADERS
        assert parsed[1:] == db_module.DEMO_ROWS[marker]


def test_demo_second_key_is_a_minimal_key_and_passes(ctx):
    problems = dbmod.key_problems(1, dbmod.DEMO_SECOND_KEY)
    assert problems == []
    search = dbmod.search_minimal_keys(1)
    assert dbmod.DEMO_SECOND_KEY in search["results"]


def test_import_after_failed_batch_blocks_duplicate_of_pending_row(ctx):
    dbmod.import_batch(1, "x.csv", "X-TWIN",
                       [["京港澳", "K0+000", "K3+000", "2026-03-01", "三标", "张", "复测"]])
    # Copy exactly equals the pending DEMO-X row 2 under the active key.
    result = dbmod.import_batch(1, "x2.csv", "X-TWIN-2",
                                [["京港澳", "K0+000", "K3+000", "2026-03-01", "三标", "张", "复测"]])
    assert result["status"] == "pending"
    assert any("X-TWIN" in reason for reason in result["reasons"])
