#!/usr/bin/env python3
"""Frozen checkpoint control (64 pairs) or comparison (36 balanced rounds).

The control must pass before comparison starts. Every process uses explicit CPU
roles and verifies recovery. Raw output and failures are retained. No timings
are discarded except the two predeclared warmups per label.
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
import checkpoint_stats as stats

WORKLOAD = {"threads": 4, "keys": 4000000, "ops": 40000000, "io_threads": 8}
POLICY = {"control_pairs": 64, "comparison_rounds": 36, "warmups_per_label": 2,
          "seed": stats.SEED, "resamples": stats.RESAMPLES, "confidence": 0.95,
          "estimator": "median_paired_log_speed_ratio", "strata": "execution_order",
          "aa_width_limit": 0.02, "aa_interval": [stats.LOWER, stats.UPPER]}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("control", "compare", "pair"))
    parser.add_argument("out", type=Path)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--cpp", type=Path)
    parser.add_argument("--control", type=Path)
    parser.add_argument("--log-root", type=Path, default=Path("/dev/shm"))
    parser.add_argument(
        "--rust-io-threads",
        type=int,
        default=WORKLOAD["io_threads"],
        help="Rust I/O worker thread count for pair mode (default 8).",
    )
    parser.add_argument(
        "--rounds",
        type=int,
        default=6,
        help="Balanced alternating pair count for pair mode (default 6, must be even >= 2).",
    )
    args = parser.parse_args(argv)
    if args.mode == "compare":
        if not (args.candidate and args.cpp and args.control):
            parser.error("compare requires --candidate, --cpp and --control")
    elif args.mode == "pair":
        if not args.cpp:
            parser.error("pair requires --cpp")
        if args.candidate or args.control:
            parser.error("pair does not take --candidate or --control")
        if not 1 <= args.rust_io_threads <= 256:
            parser.error("--rust-io-threads must be in 1..=256")
        if args.rounds < 2 or args.rounds % 2 != 0:
            parser.error("--rounds must be an even integer >= 2")
        io_settings = affinity.bench_io_settings()
        if io_settings["io_backend"] == "io_uring" and args.rust_io_threads != 1:
            parser.error("RASTER_BENCH_IO_BACKEND=io_uring requires --rust-io-threads 1")
        return args, io_settings
    return args, None


def main(argv=None):
    args, io_settings = parse_args(argv)
    base = args.baseline.resolve(strict=True)
    binding = affinity.manifest()
    code_hashes = {name: digest(Path(__file__).with_name(name)) for name in
                   ("checkpoint_run.py", "checkpoint_stats.py", "affinity.py")}
    if args.mode == "control":
        binaries = {"a": base, "b": base}
        engines = {"a": "rust", "b": "rust"}
        workload = WORKLOAD
        policy = POLICY
    elif args.mode == "compare":
        control = json.loads((args.control / "summary.json").read_text())
        if not control["accepted"] or control["mode"] != "control":
            raise RuntimeError("same-binary control did not pass")
        if control["binding"] != binding or control["workload"] != WORKLOAD or control["policy"] != POLICY:
            raise RuntimeError("control measurement configuration differs")
        if control["binary_hashes"]["a"] != digest(base) or control["code_hashes"] != code_hashes:
            raise RuntimeError("baseline binary or runner changed after control")
        binaries = {"base": base, "candidate": args.candidate.resolve(strict=True), "cpp": args.cpp.resolve(strict=True)}
        engines = {"base": "rust", "candidate": "rust", "cpp": "cpp"}
        workload = WORKLOAD
        policy = POLICY
    else:
        binaries = {"rust": base, "cpp": args.cpp.resolve(strict=True)}
        engines = {"rust": "rust", "cpp": "cpp"}
        workload = {
            **WORKLOAD,
            "io_threads": args.rust_io_threads,
            "direct": io_settings["direct"],
            "io_backend": io_settings["io_backend"],
        }
        policy = {**POLICY, "pair_rounds": args.rounds, "gate": "median_speed_ratio >= 1.0"}
    args.out.mkdir(parents=True, exist_ok=False)
    metadata = {"mode": args.mode, "binding": binding, "workload": workload, "policy": policy,
                "binary_hashes": {name: digest(path) for name, path in binaries.items()}, "code_hashes": code_hashes}
    (args.out / "manifest.json").write_text(json.dumps(metadata, indent=2))
    environment = affinity.process_environment()
    threads, keys, ops = (workload[k] for k in ("threads", "keys", "ops"))

    def invoke(label, arguments, stem, workers):
        io_threads = workload["io_threads"]
        worker_first = (
            affinity.rust_aux_threads(io_threads, devices=1)
            if engines[label] == "rust"
            else 0
        )
        command = affinity.command(
            binaries[label],
            arguments,
            engines[label],
            workers,
            io_threads,
            worker_first=worker_first,
        )
        (args.out / (stem + ".command.json")).write_text(json.dumps(command))
        run = subprocess.run(command, capture_output=True, text=True, env=environment, timeout=900)
        (args.out / (stem + ".stdout")).write_text(run.stdout)
        (args.out / (stem + ".stderr")).write_text(run.stderr)
        run.check_returncode()
        roles = affinity.verify(run.stderr, workers)
        (args.out / (stem + ".affinity.json")).write_text(json.dumps(roles, indent=2))
        return json.loads(run.stdout.strip().splitlines()[-1])

    def measure(label, stem):
        directory = Path(tempfile.mkdtemp(prefix="raster-checkpoint-review-", dir=args.log_root))
        path = str(directory) + "/"
        run = invoke(label, ["run", threads, keys, ops, path], stem + "-run", threads)
        if (run["threads"], run["keys"], run["ops"]) != (threads, keys, ops):
            raise RuntimeError("workload mismatch")
        recovered = invoke(label, ["recover", threads, keys, run["token"], path], stem + "-recover", 0)
        expected = keys * (keys - 1) // 2 + run["persisted_serials"]
        if recovered["persisted_serials"] != run["persisted_serials"] or recovered["sum"] != expected or recovered["expected"] != expected:
            raise RuntimeError("checkpoint recovery business check failed")
        row = {"mops": ops * 1000 / run["elapsed_ns"], "checkpoint_ns": run["checkpoint_ns"],
               "mops_during": run["ops_during_checkpoint"] * 1000 / run["checkpoint_ns"], "recover_ns": recovered["recover_ns"]}
        shutil.rmtree(directory)
        return row

    for warmup in range(policy["warmups_per_label"]):
        for label in binaries:
            measure(label, f"warmup-{warmup}-{label}")
            print(f"warmup {warmup + 1} {label}: verified", flush=True)
    pairs = []
    if args.mode == "control":
        orders = [("a", "b"), ("b", "a")]
        rounds = policy["control_pairs"]
    elif args.mode == "compare":
        orders = list(itertools.permutations(binaries))
        rounds = policy["comparison_rounds"]
    else:
        orders = [("cpp", "rust"), ("rust", "cpp")]
        rounds = args.rounds
    for iteration in range(rounds):
        order = orders[iteration % len(orders)]
        rows = {label: measure(label, f"round-{iteration:02d}-{label}") for label in order}
        pairs.append({"round": iteration, "order": "/".join(order), "rows": rows})
        (args.out / "pairs.json").write_text(json.dumps(pairs, indent=2))
        print(f"{args.mode} {iteration + 1}/{rounds}: business and affinity verified", flush=True)
    if args.mode == "control":
        results = [stats.evaluate(pairs, "a", "b", control=True)]
        accepted = all(result["accepted"] for result in results)
    elif args.mode == "compare":
        results = [stats.evaluate(pairs, "base", "candidate"), stats.evaluate(pairs, "cpp", "candidate", minimum=1.0)]
        accepted = all(result["accepted"] for result in results)
    else:
        comparison = stats.evaluate(pairs, "cpp", "rust", minimum=1.0)
        accepted = all(metric["speed_ratio"] >= 1.0 for metric in comparison["metrics"].values())
        comparison["median_accepted"] = accepted
        results = [comparison]
    medians = {label: {metric: statistics.median(pair["rows"][label][metric] for pair in pairs) for metric in stats.METRICS} for label in binaries}
    summary = {**metadata, "medians": medians, "comparisons": results, "accepted": accepted}
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary), flush=True)
    if not summary["accepted"]:
        raise SystemExit("checkpoint statistical gate failed; all evidence retained")


if __name__ == "__main__":
    main()
