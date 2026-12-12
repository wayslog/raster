import argparse
import re
import sys
from collections import defaultdict
from pathlib import Path


SOURCE = Path(__file__).resolve().parents[1] / "src"
PUBLIC = re.compile(r"^(\s*)pub\s+(?:(?:const|async|unsafe)\s+)*fn\s+(\w+)\b")
OPERATIONS = {"read", "upsert", "rmw", "delete"}
COMMON = OPERATIONS | {
    "read_with_options", "rmw_with_options", "delete_with_options",
    "lookup", "lookup_head", "update", "conditional_insert",
    "start_session", "start_session_with_guid", "continue_session",
    "try_start_session", "try_start_session_with_guid",
    "try_start_session_timeout", "try_start_session_with_guid_timeout",
    "pause", "resume", "resume_timeout", "refresh",
    "complete_pending", "complete_pending_wait", "complete_pending_future",
    "complete_pending_compactions", "scan", "scan_records", "scan_concurrent",
    "scan_concurrent_with_buffers", "worker", "next_page", "next_record", "records",
    "grow_index", "shift_begin_address", "shift_read_only_to", "wait_for_flushes",
    "checkpoint", "checkpoint_index", "checkpoint_hybrid_log", "checkpoint_async",
    "wait_for_checkpoint", "latest_checkpoint", "compact_hot", "compact_cold",
    "compact_hot_with_checkpoint", "compact_cold_with_checkpoint",
    "compact_hot_with_options", "compact_cold_with_options",
}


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


def test_only_lines(source):
    """Find test items by their attributes and rustfmt closing indentation."""
    excluded = set()
    for index, text in enumerate(source):
        if index + 1 in excluded or text.strip() not in (
            "#[test]", "#[cfg(test)]", '#[cfg(all(test, not(feature = "stats")))]',
        ):
            continue
        indent = text[:text.index("#")]
        end = index + 1
        while source[end].strip().startswith(("#[", "//")):
            end += 1
        if not source[end].endswith(";"):
            while source[end] not in (indent + "}", indent + "};"):
                end += 1
        excluded.update(range(index + 1, end + 2))
    return excluded


def check(report, default_features=False):
    called, hits = read_coverage(report)
    entries = store_entries = test_entries = 0
    methods = lines = core_methods = core_lines = 0
    production = covered = 0
    seen = set()
    missing = []
    for file in sorted(SOURCE.rglob("*.rs")):
        path = file.relative_to(SOURCE)
        store = path.parts[0] in ("store", "tier")
        if default_features and path.parts[0] == "stats":
            continue
        if path.parts[:2] == ("device", "io_uring") and path not in hits and (
            default_features or sys.platform != "linux"
        ):
            continue
        source = file.read_text(encoding="utf-8").splitlines()
        excluded = test_only_lines(source)
        for line, count in hits[path].items():
            if line not in excluded:
                production += 1
                covered += count > 0
        for start, text in enumerate(source, 1):
            match = PUBLIC.match(text)
            if not match:
                continue
            if (
                default_features and start > 1
                and source[start - 2].strip() == '#[cfg(feature = "stats")]'
            ):
                continue
            indent, name = match.groups()
            entries += 1
            test_entries += start in excluded
            if start not in called[path]:
                missing.append(f"src/{path}:{start} {name} was never called")
            if not store:
                continue
            store_entries += 1
            if name not in COMMON:
                continue
            seen.add(name)
            methods += 1
            core_methods += name in OPERATIONS
            end = source.index(indent + "}", start) + 1
            if start not in hits[path]:
                missing.append(f"src/{path}:{start} {name} has no line coverage")
            for line in range(start, end + 1):
                if line in hits[path]:
                    lines += 1
                    core_lines += name in OPERATIONS
                    if not hits[path][line]:
                        missing.append(f"src/{path}:{line} {name} missed this line")
    if COMMON - seen:
        missing.append(f"Missing common methods: {', '.join(sorted(COMMON - seen))}")
    if not production or not lines:
        sys.exit("No production or operation coverage found")
    print(f"Production lines: {covered}/{production} ({covered / production:.2%})")
    if covered * 100 < production * 95:
        missing.append("Production line coverage is below 95%")
    if missing:
        sys.exit("\n".join(missing))
    print(f"Covered {entries} public functions including {store_entries} in store and tier")
    print(f"Of these, {test_entries} declarations are test-only")
    print(f"Covered {lines} lines in {methods} common methods")
    print(f"Covered {core_lines} lines in {core_methods} read and write operations")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Check Rust entry points and operation coverage")
    parser.add_argument("lcov", type=Path, help="LCOV report from cargo llvm-cov")
    parser.add_argument(
        "--default-features", action="store_true", help="Check a default-features build"
    )
    args = parser.parse_args()
    with args.lcov.open(encoding="utf-8") as report:
        check(report, args.default_features)
