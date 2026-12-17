#!/usr/bin/env python3
"""Revalidate fixed workloads with mandatory role affinity and frozen binaries.

Usage:
  fixed_run.py MODE OUT CPP BASE CANDIDATE [--log-root /dev/shm] [--p99-gate] [--rust-io-threads N]
  fixed_run.py MODE OUT CPP RUST --pair [--log-root /dev/shm] [--p99-gate] [--rust-io-threads N]
MODE is memory, disk, or compact. Disk binaries must all use end-to-end samples.
Six balanced orders provide wall-clock medians. Resident cycles use six rounds,
or 24 for upsert/shared-hot/4, including process initialization on both sides.
"""
import argparse
import hashlib
import itertools
import json
import shutil
import statistics
import subprocess
import tempfile
from pathlib import Path

import affinity

COUNT = 2_000_000
KEYS = 16_000_000
STRIDE = 64


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("memory", "disk", "compact"))
    parser.add_argument("out", type=Path)
    parser.add_argument("cpp", type=Path)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path, nargs="?", default=None)
    parser.add_argument(
        "--pair",
        action="store_true",
        help="Compare two engines (cpp vs rust) in six balanced alternating pairs.",
    )
    parser.add_argument(
        "--p99-gate",
        action="store_true",
        help="Require cpp_p99_ratio <= 1.0 on latency-measured workloads.",
    )
    parser.add_argument(
        "--rust-io-threads",
        type=int,
        default=8,
        help="Rust I/O worker thread count for disk/compact modes (default 8).",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=COUNT,
        help=f"Operation count for memory/disk modes (default {COUNT}, must be a positive multiple of 4).",
    )
    parser.add_argument(
        "--case", action="append", metavar="OP/DETAIL/THREADS",
        help="Run an exact case from summary.json. Repeat to select multiple cases.",
    )
    parser.add_argument("--log-root", type=Path, default=Path("/dev/shm"))
    args = parser.parse_args(argv)
    if args.pair:
        if args.candidate is not None:
            parser.error("--pair takes only two binaries: CPP and RUST")
    elif args.candidate is None:
        parser.error("candidate binary is required unless --pair is set")
    if not 1 <= args.rust_io_threads <= 256:
        parser.error("--rust-io-threads must be in 1..=256")
    if args.count < 4 or args.count % 4 != 0:
        parser.error("--count must be a positive multiple of 4")
    io_settings = affinity.bench_io_settings()
    if args.mode != "memory" and io_settings["io_backend"] == "io_uring" and args.rust_io_threads != 1:
        parser.error("RASTER_BENCH_IO_BACKEND=io_uring requires --rust-io-threads 1")
    if args.mode == "memory":
        cases = [(op, dist, threads) for op in ("read", "upsert", "rmw")
                 for dist in ("uniform", "worker-hot", "shared-hot") for threads in (1, 4)]
    elif args.mode == "disk":
        cases = [(op, cache, threads) for op, cache in
                 (("read", 0), ("rmw", 0), ("hotread", 0), ("hotread", 256)) for threads in (1, 4)]
    else:
        cases = [("compact", 0, 4)]
    named = {f"{op}/{detail}/{threads}": (op, detail, threads) for op, detail, threads in cases}
    if args.case:
        unknown = set(args.case) - named.keys()
        if unknown:
            parser.error(f"unknown {args.mode} cases: {', '.join(sorted(unknown))}")
    args.cases = [case for name, case in named.items() if not args.case or name in args.case]
    return args, io_settings


def main(argv=None):
    args, io_settings = parse_args(argv)
    count = args.count
    if args.pair:
        binaries = {
            "cpp": args.cpp.resolve(strict=True),
            "rust": args.base.resolve(strict=True),
        }
    else:
        binaries = {name: getattr(args, name).resolve(strict=True) for name in ("cpp", "base", "candidate")}
    orders = [("cpp", "rust"), ("rust", "cpp")] * 3 if args.pair else list(itertools.permutations(binaries))
    args.out.mkdir(parents=True, exist_ok=False)
    manifest = {
        "binding": affinity.manifest(),
        "mode": args.mode,
        "cases": [f"{op}/{detail}/{threads}" for op, detail, threads in args.cases],
        "pair": args.pair,
        "p99_gate": args.p99_gate,
        "count": count,
        "rounds": len(orders),
        "direct": io_settings["direct"],
        "io_backend": io_settings["io_backend"],
        "rust_io_threads": args.rust_io_threads if args.mode != "memory" else 0,
        "binary_hashes": {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in binaries.items()},
        "runner_hash": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "affinity_hash": hashlib.sha256(Path(affinity.__file__).read_bytes()).hexdigest(),
    }
    (args.out / "manifest.json").write_text(json.dumps(manifest, indent=2))
    summary = []
    target = "rust" if args.pair else "candidate"
    for op, detail, threads in args.cases:
        case = f"{op}/{detail}/{threads}"
        tag = case.replace("/", "-")
        business = None

        def invoke(name, label, instrument=False):
            nonlocal business
            directory = None
            engine = "cpp" if name == "cpp" else "rust"
            if args.mode == "memory":
                arguments = [op, detail, threads, count, STRIDE]
                workers, io_threads, worker_first = threads, 0, 0
            else:
                directory = Path(tempfile.mkdtemp(prefix="raster-fixed-review-", dir=args.log_root))
                path = str(directory) + "/"
                arguments = ([op, threads, KEYS, count, STRIDE, path, detail] if args.mode == "disk"
                             else [threads, KEYS, path])
                # Compaction's calling thread also does work on the coordinator CPU.
                workers = threads if args.mode == "disk" else threads - 1
                io_threads = args.rust_io_threads
                worker_first = affinity.rust_aux_threads(io_threads, devices=1) if engine == "rust" else 0
            command = affinity.command(binaries[name], arguments, engine, workers, io_threads, worker_first=worker_first)
            if instrument:
                command = ["perf", "stat", "-x,", "-e", "instructions:u,cycles:u", "-o",
                           str(args.out / (label + ".perf")), "--", *command]
            (args.out / (label + ".command.json")).write_text(json.dumps(command))
            run = subprocess.run(command, env=affinity.process_environment(), capture_output=True, text=True, timeout=1800)
            (args.out / (label + ".stdout")).write_text(run.stdout)
            (args.out / (label + ".stderr")).write_text(run.stderr)
            run.check_returncode()
            roles = affinity.verify(run.stderr, workers)
            (args.out / (label + ".affinity.json")).write_text(json.dumps(roles, indent=2))
            row = json.loads(run.stdout.strip().splitlines()[-1])
            assert row["threads"] == threads and row["engine"] == engine
            if args.mode == "compact":
                assert row["keys"] == KEYS and row["sum"] == row["expected"]
                actual = {field: row[field] for field in ("sum", "compacted_bytes", "size_before", "size_after")}
            else:
                assert row["count"] == count
                actual = {field: row[field] for field in ("checksum", "digest", "samples")}
                if args.mode == "disk":
                    expected = threads * sum((i & 63) == ((i // 64) & 63) for i in range(count // threads))
                    assert row["keys"] == KEYS and row["latency_scope"] == "end_to_end"
                    assert row["samples"] == expected and 0 < row["pending_samples"] <= row["samples"]
            if business is None:
                business = actual
            assert actual == business, (case, name, actual, business)
            if instrument:
                for line in (args.out / (label + ".perf")).read_text().splitlines():
                    values = line.split(",")
                    if len(values) > 2 and values[2] in ("instructions:u", "cycles:u"):
                        row[values[2]] = int(values[0])
                assert row["cycles:u"] > 0 and row["instructions:u"] > 0
            if directory:
                shutil.rmtree(directory)
            return row

        runs = {name: [] for name in binaries}
        for name in binaries:
            invoke(name, f"{tag}-warmup-{name}")
        for iteration, order in enumerate(orders):
            for name in order:
                runs[name].append(invoke(name, f"{tag}-round-{iteration}-{name}"))
        result = {"case": case}
        for name, rows in runs.items():
            if args.mode == "compact":
                result[name] = {"compact_ns": statistics.median(row["compact_ns"] for row in rows)}
            else:
                result[name] = {"mops": statistics.median(count * 1000 / row["elapsed_ns"] for row in rows),
                                "p99_ns": statistics.median(row["p99_ns"] for row in rows),
                                "pending": statistics.median(row.get("pending", 0) for row in rows)}
        if args.mode == "memory":
            stat_runs = {name: [] for name in binaries}
            stat_rounds = 24 if (op, detail, threads) == ("upsert", "shared-hot", 4) else 6
            for iteration in range(stat_rounds):
                for name in orders[iteration % len(orders)]:
                    stat_runs[name].append(invoke(name, f"{tag}-stat-{iteration}-{name}", True))
            for name, rows in stat_runs.items():
                for metric in ("cycles:u", "instructions:u"):
                    result[name][metric] = statistics.median(row[metric] for row in rows) / count
            if not args.pair:
                result["cycles_ratio"] = result["candidate"]["cycles:u"] / result["base"]["cycles:u"]
            else:
                result["cpp_cycles_ratio"] = result["rust"]["cycles:u"] / result["cpp"]["cycles:u"]
        if args.mode == "compact":
            if not args.pair:
                result["base_speed_ratio"] = result["base"]["compact_ns"] / result["candidate"]["compact_ns"]
            result["cpp_speed_ratio"] = result["cpp"]["compact_ns"] / result[target]["compact_ns"]
        else:
            if not args.pair:
                result["base_speed_ratio"] = result["candidate"]["mops"] / result["base"]["mops"]
                result["base_p99_ratio"] = result["candidate"]["p99_ns"] / result["base"]["p99_ns"]
            result["cpp_speed_ratio"] = result[target]["mops"] / result["cpp"]["mops"]
            result["cpp_p99_ratio"] = result[target]["p99_ns"] / result["cpp"]["p99_ns"]
        p99_ok = (not args.p99_gate) or args.mode == "compact" or result["cpp_p99_ratio"] <= 1.0
        if args.pair:
            result["accepted"] = result["cpp_speed_ratio"] >= 1.0 and p99_ok
        else:
            result["accepted"] = (result["base_speed_ratio"] >= .98 and result["cpp_speed_ratio"] >= 1
                                  and result.get("cycles_ratio", 1) <= 1.03
                                  and result.get("base_p99_ratio", 1) <= 1 / .98
                                  and p99_ok)
        summary.append(result)
        (args.out / "summary.json").write_text(json.dumps(summary, indent=2))
        print(json.dumps(result), flush=True)
    if not all(row["accepted"] for row in summary):
        raise SystemExit("fixed workload gate failed; raw evidence retained")


if __name__ == "__main__":
    main()
