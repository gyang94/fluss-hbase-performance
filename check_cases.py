"""Generate expected keys for offline checks without connecting to a database."""

import argparse
import hashlib
import json
import struct


WINDOWS = {"S01": 100, "S02": 10, "S03": 500, "R01": 100}
PREFIXES = {"P01": 1000, "P02": 100, "P03": 10}
# (minimum score, maximum rows). None means all matching rows.
FILTERS = {
    "F01": (100, None), "F02": (190, None), "F03": (199, None), "F04": (200, None),
    "L01": (100, 10), "L02": (100, 1), "L03": (100, 50),
    "L04": (190, 10), "L05": (199, 10),
}
CASES = sorted([*WINDOWS, *PREFIXES, *FILTERS, "G01", "G02", "S04", "R02", "R03"])


def expected(case, uid, start, rows):
    """Return an ordered reference list. Sort actual prefix results before comparing."""
    width = PREFIXES.get(case, 1000)
    users = rows // width
    if not 0 <= uid < users:
        raise ValueError(f"uid must be in [0, {users})")
    if case in ("G01", "G02") or case in WINDOWS:
        if not 0 <= start <= width - WINDOWS.get(case, 1):
            raise ValueError("start would put the key or window outside the user prefix")
    if case in ("G01", "G02"):
        return [(uid, start)] if case == "G01" else []
    if case in ("S04", "R03"):
        if uid + 10 >= users:
            raise ValueError("cross-user range requires uid + 10 < user count")
        low = uid * width + 500
        keys = [divmod(i, width) for i in range(low, low + 10000)]
        return keys if case == "S04" else keys[::-1]
    if case in PREFIXES:
        seqs = range(width)
    elif case in WINDOWS:
        seqs = range(start, start + WINDOWS[case])
        if case == "R01":
            seqs = reversed(seqs)
    elif case == "R02":
        seqs = range(width - 1, width - 11, -1)
    else:
        threshold, limit = FILTERS[case]
        seqs = [s for s in range(width)
                if s % 5 == 1 and (73 * (s // 5) + uid) % 200 >= threshold][:limit]
    return [(uid, seq) for seq in seqs]


def check():
    # Each uid residue modulo 200 determines one score distribution.
    counts = {"F01": 100, "F02": 10, "F03": 1, "F04": 0,
              "L01": 10, "L02": 1, "L03": 50, "L04": 10, "L05": 1}
    for uid in range(200):
        for case, count in counts.items():
            keys = expected(case, uid, 0, 1_000_000)
            assert len(keys) == count and keys == sorted(set(keys)), (case, uid)
            if case.startswith("L"):
                threshold, limit = FILTERS[case]
                # 137 is the multiplicative inverse of 73 modulo 200.
                matches = sorted((uid, 5 * ((score - uid) * 137 % 200) + 1)
                                 for score in range(threshold, 200))
                assert keys == matches[:limit], (case, uid)
    for uid in (0, 999):
        for start in (0, 900):
            forward = expected("S01", uid, start, 1_000_000)
            assert forward[::-1] == expected("R01", uid, start, 1_000_000)
            assert forward[0] == (uid, start) and forward[-1] == (uid, start + 99)
        for case, count in {**PREFIXES, **WINDOWS, "G01": 1, "G02": 0, "R02": 10}.items():
            assert len(expected(case, uid, 0, 1_000_000)) == count
    for uid in (0, 1000 // 90 - 5, 989):
        span = expected("S04", uid, 0, 1_000_000)
        assert span[::-1] == expected("R03", uid, 0, 1_000_000)
        assert len(set(span)) == 10000 and span == sorted(span)
        assert span[0] == (uid, 500) and span[-1] == (uid + 10, 499)
    assert expected("R02", 42, 0, 1_000_000) == [(42, s) for s in range(999, 989, -1)]
    print(f"OK: {len(CASES)} read cases, 200 score distributions, range and limit checks")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=CASES, help="omit to run offline checks")
    parser.add_argument("--uid", type=int, default=42)
    parser.add_argument("--start", type=int, default=200, help="point seq or window start")
    parser.add_argument("--rows", type=int, default=100_000_000)
    parser.add_argument("--all", action="store_true", help="show every expected key")
    args = parser.parse_args()
    if args.rows <= 0 or args.rows % 1000:
        parser.error("rows must be a positive multiple of 1000")
    if not args.case:
        if not __debug__:
            parser.error("run without -O so assertions are enabled")
        check()
        return
    try:
        keys = expected(args.case, args.uid, args.start, args.rows)
    except ValueError as exc:
        parser.error(str(exc))
    raw = b"".join(struct.pack(">QI", *key) for key in keys)
    result = {"case": args.case, "count": len(keys), "sha256": hashlib.sha256(raw).hexdigest()}
    if args.case == "G02":
        result["query_key"] = [args.rows // 1000 + args.uid, args.start]
    if args.all or len(keys) <= 10:
        result["keys"] = keys
    else:
        result.update(first=keys[0], last=keys[-1])
    print(json.dumps(result))


if __name__ == "__main__":
    main()
