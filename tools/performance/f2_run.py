#!/usr/bin/env python3
"""Alternate F2 measurements on one or more Linux CPUs."""

import argparse
import hashlib
import json
from pathlib import Path
import statistics
import subprocess
import tempfile

import affinity


WORKLOADS = (
    ("migrate", 1),
    ("resident", 1_000_000),
    ("index", 8192),
    ("both", 8192),
    ("rmw", 8192),
)
MULTI_WORKER_DEFAULTS = ("resident", "index", "both", "rmw")
WARMUP_AND_PAIRS = 7
RUST_F2_DEVICES = 3
RUST_F2_AUX_THREADS = 24
CPP_F2_AUX_THREADS = 1


def ratios(workload, pairs):
    if workload == "migrate":
        return {
            field: statistics.median(pair["rust"][field] / pair["cpp"][field] for pair in pairs)
            for field in ("migration_ns", "checkpoint_ns", "recover_ns", "data_bytes", "index_bytes")
        }
    return {
        "throughput": statistics.median(
            pair["cpp"]["elapsed_ns"] / pair["rust"]["elapsed_ns"] for pair in pairs
        ),
        "p99": statistics.median(pair["rust"]["p99_ns"] / pair["cpp"]["p99_ns"] for pair in pairs),
    }


def parse_cpus(value, threads):
    parts = [item.strip() for item in value.split(",") if item.strip()]
    if not parts:
        raise argparse.ArgumentTypeError("--cpus must list at least one CPU id")
    cpus = []
    for item in parts:
        try:
            cpu = int(item)
        except ValueError as err:
            raise argparse.ArgumentTypeError(f"invalid CPU id: {item}") from err
        if cpu < 0:
            raise argparse.ArgumentTypeError(f"CPU id must be non-negative: {cpu}")
        cpus.append(cpu)
    if len(set(cpus)) < threads:
        raise argparse.ArgumentTypeError(
            f"--cpus requires at least {threads} distinct CPUs, got {len(set(cpus))}"
        )
    return cpus


def select_workloads(selected_arg, threads):
    by_name = dict(WORKLOADS)
    if selected_arg is None:
        names = [name for name, _ in WORKLOADS] if threads == 1 else list(MULTI_WORKER_DEFAULTS)
    else:
        names = [item.strip() for item in selected_arg.split(",") if item.strip()]
        if not names:
            raise SystemExit("--workloads must list at least one workload")
        unknown = [name for name in names if name not in by_name]
        if unknown:
            raise SystemExit(f"unknown workloads: {', '.join(unknown)}")
    return [(name, by_name[name]) for name in names]


def build_command(args, binary, engine, workload, root, requests, cpu_spec):
    engine_args = [workload, root, str(requests)]
    if args.threads > 1:
        engine_args.append(str(args.threads))
    if args.pin:
        pin_workers = args.threads - 1 if workload == "migrate" else args.threads
        worker_first = (
            affinity.rust_aux_threads(args.rust_io_threads, devices=RUST_F2_DEVICES)
            if engine == "rust"
            else CPP_F2_AUX_THREADS
        )
        command = affinity.command(
            binary,
            engine_args,
            engine,
            pin_workers,
            io_threads=args.rust_io_threads,
            worker_first=worker_first,
        )
        return command, affinity.process_environment(), pin_workers
    command = ["taskset", "-c", cpu_spec, str(binary), *engine_args]
    env = affinity.process_environment()
    if engine == "rust":
        env["RASTER_BENCH_IO_THREADS"] = str(args.rust_io_threads)
    return command, env, None


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("cpp", type=Path)
    parser.add_argument("rust", type=Path)
    binding = parser.add_mutually_exclusive_group(required=True)
    binding.add_argument("--cpu", type=int, help="Pin both engines to one logical CPU via taskset.")
    binding.add_argument(
        "--cpus",
        type=str,
        help="Pin both engines to a comma-separated CPU list via taskset (e.g. 4,5,6,7).",
    )
    binding.add_argument(
        "--pin",
        action="store_true",
        help="Pin coordinator, auxiliary, and worker threads via RASTER_BENCH_PIN_LIBRARY.",
    )
    parser.add_argument("--threads", type=int, default=1, help="Number of F2 worker threads.")
    parser.add_argument(
        "--rust-io-threads",
        type=int,
        default=8,
        help="Rust I/O worker thread count per device (default 8).",
    )
    parser.add_argument(
        "--workloads",
        type=str,
        default=None,
        help="Optional comma-separated subset of migrate,resident,index,both,rmw.",
    )
    parser.add_argument(
        "--screen", action="store_true",
        help="Measure one pair per explicit workload without warmup and write screen.json.",
    )
    parser.add_argument("--log-root", type=Path, default=Path("/tmp"))
    args = parser.parse_args(argv)

    if args.screen and args.workloads is None:
        parser.error("--screen requires --workloads")
    if args.threads < 1:
        parser.error("--threads must be at least 1")
    if not 1 <= args.rust_io_threads <= 256:
        parser.error("--rust-io-threads must be in 1..=256")
    if args.cpu is not None and args.cpu < 0:
        parser.error("--cpu must be non-negative")
    cpu_spec = None
    if args.cpu is not None:
        cpu_spec = str(args.cpu)
    elif args.cpus is not None:
        try:
            cpus = parse_cpus(args.cpus, args.threads)
        except argparse.ArgumentTypeError as err:
            parser.error(str(err))
        cpu_spec = ",".join(map(str, cpus))
    elif args.pin:
        if not 1 <= args.threads <= len(affinity.WORKERS):
            parser.error(f"--pin supports 1..={len(affinity.WORKERS)} threads")
        affinity.pin_library()
    io_settings = affinity.bench_io_settings()
    if io_settings["io_backend"] == "io_uring" and args.rust_io_threads != 1:
        parser.error("RASTER_BENCH_IO_BACKEND=io_uring requires --rust-io-threads 1")
    return args, cpu_spec, io_settings


def main(argv=None):
    args, cpu_spec, io_settings = parse_args(argv)

    selected = select_workloads(args.workloads, args.threads)
    binaries = {engine: getattr(args, engine).resolve(strict=True) for engine in ("cpp", "rust")}
    args.output.mkdir(parents=True, exist_ok=False)
    manifest = {
        "threads": args.threads,
        "workloads": [name for name, _ in selected],
        "screen": args.screen,
        "direct": io_settings["direct"],
        "io_backend": io_settings["io_backend"],
        "rust_io_threads": args.rust_io_threads,
        "binary_hashes": {
            engine: hashlib.sha256(path.read_bytes()).hexdigest()
            for engine, path in binaries.items()
        },
        "runner_hash": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "affinity_hash": hashlib.sha256(Path(affinity.__file__).read_bytes()).hexdigest(),
    }
    if args.pin:
        binding = affinity.manifest()
        manifest["binding"] = binding
        (args.output / "affinity.json").write_text(json.dumps(binding, indent=2) + "\n")
    (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

    results = {}
    report = args.output / ("screen.json" if args.screen else "summary.json")
    for workload, requests in selected:
        pairs = []
        for index in range(1 if args.screen else WARMUP_AND_PAIRS):
            pair = {}
            order = ("cpp", "rust") if index % 2 == 0 else ("rust", "cpp")
            for engine in order:
                label = args.output / f"{workload}-{engine}-{index}"
                with tempfile.TemporaryDirectory(prefix="raster-f2-", dir=args.log_root) as root:
                    command, env, pin_workers = build_command(
                        args, binaries[engine], engine, workload, root, requests, cpu_spec
                    )
                    label.with_suffix(".command.json").write_text(json.dumps(command) + "\n")
                    run = subprocess.run(
                        command, env=env, capture_output=True, text=True, timeout=900
                    )
                label.with_suffix(".stdout").write_text(run.stdout)
                label.with_suffix(".stderr").write_text(run.stderr)
                run.check_returncode()
                if pin_workers is not None:
                    receipts = affinity.verify(run.stderr, pin_workers)
                    label.with_suffix(".affinity.json").write_text(
                        json.dumps(receipts, indent=2) + "\n"
                    )
                pair[engine] = json.loads(run.stdout.splitlines()[-1])
            assert pair["cpp"]["checksum"] == pair["rust"]["checksum"]
            assert all(row.get("threads", 1) == args.threads for row in pair.values())
            if workload != "migrate":
                expected = 0 if workload == "resident" else requests
                assert all(
                    row["requests"] == requests and row["pending"] == expected
                    for row in pair.values()
                )
            if index or args.screen:
                pairs.append(pair)
        results[workload] = {
            "threads": args.threads,
            "ratios": ratios(workload, pairs),
            "pairs": pairs,
        }
        report.write_text(json.dumps(results, indent=2) + "\n")
        print(workload, results[workload]["ratios"], flush=True)


if __name__ == "__main__":
    main()
