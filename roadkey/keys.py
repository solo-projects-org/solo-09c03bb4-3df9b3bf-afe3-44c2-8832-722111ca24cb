"""Key selection and minimality search over road-inspection rows.

Pure functions over a list of row mappings.  A row mapping is
``{column_name: value_or_None}``.  The module is deliberately independent
of SQLite and Flask so the rules can be unit-tested in isolation.
"""

from itertools import combinations


def normalize_value(value):
    """Collapse a raw CSV cell to a comparable string; empty means missing."""
    if value is None:
        return None
    value = str(value).strip()
    return value if value else None


def normalize_row(headers, raw):
    """Build a normalized row from a header list and a sequence of cells."""
    row = {}
    for index, header in enumerate(headers):
        cell = raw[index] if index < len(raw) else None
        row[header] = normalize_value(cell)
    return row


def key_value(row, columns):
    """Return the key tuple for a row under the given columns."""
    return tuple(row.get(column) for column in columns)


def has_all_values(row, columns):
    return all(row.get(column) is not None for column in columns)


def candidate_columns(headers, columns):
    """Validate a user-selected column set against the table header."""
    columns = [column for column in columns if column]
    unknown = [column for column in columns if column not in headers]
    if unknown:
        raise ValueError("unknown columns: " + ", ".join(unknown))
    if len(columns) > len(headers):
        raise ValueError("too many columns")
    return columns


def duplicate_groups(rows, columns):
    """Groups of key tuples that occur more than once among key-complete rows."""
    seen = {}
    for row in rows:
        if not has_all_values(row, columns):
            continue
        value = key_value(row, columns)
        seen.setdefault(value, []).append(row)
    return {value: group for value, group in seen.items() if len(group) > 1}


def is_unique_key(rows, columns):
    """True when every row has all values and no two key-complete rows collide."""
    if not columns:
        return False
    if any(not has_all_values(row, columns) for row in rows):
        return False
    values = {key_value(row, columns) for row in rows}
    return len(values) == len(rows)


def minimal_keys(rows, candidates, max_columns=8):
    """All minimal key column-sets, each at most ``max_columns`` wide.

    A set is a key when it is unique over *all* rows.  It is minimal when no
    proper subset of it is a key.  The result is ordered by width then name,
    so callers get a stable listing.
    """
    candidates = list(candidates)
    if not candidates:
        return []
    results = []
    for width in range(1, min(max_columns, len(candidates)) + 1):
        for combo in combinations(candidates, width):
            if not is_unique_key(rows, combo):
                continue
            if any(is_unique_key(rows, [c for c in combo if c != dropped])
                   for dropped in combo):
                continue
            results.append(combo)
    return results


def counterexamples(rows, columns):
    """Rows that cannot carry the key: missing values first, then collisions.

    Returns a list of dicts with ``kind`` (``missing`` or ``collision``),
    ``key`` (the key tuple or None), and the offending ``rows`` (with their
    batch id and line number).
    """
    problems = []
    for row in rows:
        missing = [column for column in columns if row.get(column) is None]
        if missing:
            problems.append({
                "kind": "missing",
                "key": None,
                "columns": missing,
                "rows": [row],
            })
    for value, group in duplicate_groups(rows, columns).items():
        problems.append({
            "kind": "collision",
            "key": value,
            "columns": [],
            "rows": group,
        })
    return problems
