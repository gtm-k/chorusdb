"""Shared by prepare.py and run.py."""
import bisect, hashlib, re
from array import array
from collections import Counter

# What run.py writes in the `ok` column for one answer.
WRONG, SAME, TIE, ROWS_ONLY = 0, 1, 2, 3


def tidy(value):
    """Floats to nine significant digits, so the order of a parallel sum does not matter."""
    if isinstance(value, float):
        return float(f"{value:.9g}")
    return value


def digest(rows):
    """A short fingerprint of a result, whatever order the rows came in."""
    lines = sorted(repr(tuple(tidy(v) for v in row)) for row in rows)
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()[:16]


def fingerprint(row):
    """A 64-bit fingerprint of one row."""
    line = repr(tuple(tidy(v) for v in row))
    return int.from_bytes(hashlib.sha256(line.encode()).digest()[:8], "big")


CUT = re.compile(r"\s+LIMIT\s+\d+(\s+OFFSET\s+\d+)?\s*;?\s*$", re.IGNORECASE)


def without_cut(query):
    """The question without its final LIMIT (and OFFSET), or None if it does not end in one."""
    full, n = CUT.subn("", query)
    return full if n else None


def write_pool(path, prints):
    """Every row of a full answer, as sorted fingerprints (repeats kept)."""
    with open(path, "wb") as f:
        array("Q", sorted(prints)).tofile(f)


def second_look(rows, want, pool_path):
    """Judge an answer that is not the one worked out beforehand.

    A question that ends in "the first N by ..." has more than one right
    answer when rows tie at the cut. Such an answer is accepted if it has
    the right number of rows and every row of it is a row of the full
    answer without the cut (as often as it appears there). A question with
    no such cut whose answer was not the same twice during preparation can
    only be checked by its number of rows.
    """
    if len(rows) != want["rows"]:
        return WRONG
    if want.get("pool"):
        pool = array("Q")
        with open(pool_path, "rb") as f:
            pool.frombytes(f.read())
        for print_, times in Counter(fingerprint(r) for r in rows).items():
            if bisect.bisect_right(pool, print_) - bisect.bisect_left(pool, print_) < times:
                return WRONG
        return TIE
    return ROWS_ONLY if want["digest"] is None else WRONG
