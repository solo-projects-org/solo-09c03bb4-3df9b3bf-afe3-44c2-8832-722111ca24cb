import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from roadkey import keys

HEADERS = ["a", "b", "c", "d"]


def row(a=None, b=None, c=None, d=None):
    return {"a": a, "b": b, "c": c, "d": d}


def test_empty_cell_is_missing():
    assert keys.normalize_value("   ") is None
    assert keys.normalize_value(" x ") == "x"


def test_single_column_key():
    rows = [row("1", "x"), row("2", "x")]
    found = keys.minimal_keys(rows, HEADERS)
    assert list(found[0]) == ["a"]
    assert all(len(combo) == 1 for combo in found)


def test_superset_of_key_is_not_minimal():
    rows = [row("1", "x", "p"), row("2", "y", "p")]
    found = keys.minimal_keys(rows, HEADERS)
    for combo in found:
        assert combo not in [("a", "b"), ("a", "c"), ("a", "d")]


def test_key_requires_values_in_every_row():
    rows = [row("1", "x"), row("2", None)]
    # Column b has a hole, so b can never be part of a key.
    assert not keys.is_unique_key(rows, ["b"])
    # a is complete and unique here.
    assert keys.is_unique_key(rows, ["a"])
    # Any set containing b fails because values must exist in every row.
    assert not keys.is_unique_key(rows, ["a", "b"])


def test_minimal_key_full_combination():
    rows = [row("1", "x"), row("1", "y"), row("2", "x"), row("2", "y")]
    assert keys.minimal_keys(rows, ["a", "b"]) == [("a", "b")]


def test_max_columns_cap():
    rows = [row(str(i), "s") for i in range(1, 4)]
    assert keys.minimal_keys(rows, HEADERS, max_columns=1) == [("a",)]


def test_counterexamples_label_missing_and_collision():
    rows = [dict(row("1", "x"), _batch_id="B1", _line_no=2),
            dict(row("1", "x"), _batch_id="B2", _line_no=5),
            dict(row(None, "x"), _batch_id="B3", _line_no=2)]
    problems = keys.counterexamples(rows, ["a"])
    kinds = {problem["kind"] for problem in problems}
    assert kinds == {"missing", "collision"}


def test_candidate_column_validation():
    try:
        keys.candidate_columns(HEADERS, ["zzz"])
    except ValueError as exc:
        assert "unknown" in str(exc)
    else:
        raise AssertionError("expected ValueError")
