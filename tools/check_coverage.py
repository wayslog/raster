import argparse
import re
import sys
from collections import defaultdict
from pathlib import Path


SOURCE = Path(__file__).resolve().parents[1] / "src"
PUBLIC = re.compile(r"^(\s*)pub\s+(?:(?:const|async|unsafe)\s+)*fn\s+(\w+)\b")
OPERATIONS = {"read", "upsert", "rmw", "delete"}


def read_coverage(report):
    called = defaultdict(set)
    hits = defaultdict(dict)
    for row in report:
        tag, _, data = row.rstrip().partition(":")
        if tag == "SF":
            path = Path(data.replace("\\", "/").rsplit("/src/", 1)[-1].removeprefix("src/"))
            starts = {}
        elif tag == "FN":
            start, name = data.split(",", 1)
            starts[name] = int(start)
        elif tag == "FNDA":
            count, name = data.split(",", 1)
            if int(count):
                called[path].add(starts[name])
        elif tag == "DA":
            line, count, *_ = data.split(",")
            hits[path][int(line)] = int(count)
    return called, hits


def check(report):
    called, hits = read_coverage(report)
    entries = store_entries = methods = lines = 0
    missing = []
    for file in sorted(SOURCE.rglob("*.rs")):
        path = file.relative_to(SOURCE)
        store = path.parts[0] in ("store", "tier")
        if not store and path not in hits:
            continue
        source = file.read_text(encoding="utf-8").splitlines()
        for start, text in enumerate(source, 1):
            match = PUBLIC.match(text)
            if not match:
                continue
            indent, name = match.groups()
            entries += 1
            if start not in called[path]:
                missing.append(f"src/{path}:{start} {name} was never called")
            if not store:
                continue
            store_entries += 1
            if name not in OPERATIONS:
                continue
            methods += 1
            end = source.index(indent + "}", start) + 1
            for line in range(start, end + 1):
                if line in hits[path]:
                    lines += 1
                    if not hits[path][line]:
                        missing.append(f"src/{path}:{line} {name} missed this line")
    if missing:
        sys.exit("\n".join(missing))
    if not entries or not lines:
        sys.exit("No store or tier coverage found")
    print(f"Covered {entries} public functions including {store_entries} in store and tier")
    print(f"Covered {lines} lines in {methods} read and write operations")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Check Rust entry points and operation coverage")
    parser.add_argument("lcov", type=Path, help="LCOV report from cargo llvm-cov with all features")
    with parser.parse_args().lcov.open(encoding="utf-8") as report:
        check(report)
