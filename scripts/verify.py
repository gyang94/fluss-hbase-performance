"""Build both adapters and check Java's read results against the Python reference offline."""

import hashlib
import os
from pathlib import Path
import struct
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import check_cases


def verify_digests():
    target = ROOT / "benchmark-core" / "target"
    classpath = os.pathsep.join(str(target / folder) for folder in ("classes", "test-classes"))
    output = subprocess.check_output(
        ["java", "-cp", classpath, "benchmark.core.CaseDigests"], text=True
    )
    checked = set()
    for line in output.splitlines():
        case, uid, start, count, actual = line.split()
        keys = check_cases.expected(case, int(uid), int(start), 1_000_000)
        raw = b"".join(struct.pack(">QI", *key) for key in keys)
        if len(keys) != int(count) or hashlib.sha256(raw).hexdigest() != actual:
            raise SystemExit(f"Key mismatch for {case}, uid={uid}, start={start}")
        checked.add((case, int(uid)))
    expected = {(case, uid) for case in check_cases.CASES for uid in (0, 42, 989)}
    if checked != expected:
        raise SystemExit(f"Unexpected case coverage {checked ^ expected}")
    print(f"OK: Java and Python agree on {len(checked)} ordered key digests")


if __name__ == "__main__":
    subprocess.run(["mvn", *sys.argv[1:], "verify"], cwd=ROOT, check=True)
    check_cases.check()
    verify_digests()
