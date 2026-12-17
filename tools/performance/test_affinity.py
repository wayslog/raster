"""Unit tests for affinity role binding, I/O backend env parsing, and runner guards."""
import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import affinity
import checkpoint_run
import f2_run
import fixed_run
import varlen_run


def fake_stderr(threads, aux_count, aux_cpu=affinity.IO):
    lines = [f"RASTER_AFFINITY role=coordinator index=0 cpu={affinity.COORDINATOR} tid=1000"]
    tid = 2000
    for i in range(aux_count):
        lines.append(f"RASTER_AFFINITY role=auxiliary index={i} cpu={aux_cpu} tid={tid}")
        tid += 1
    for i, cpu in enumerate(affinity.WORKERS[:threads]):
        lines.append(f"RASTER_AFFINITY role=worker index={i} cpu={cpu} tid={tid}")
        tid += 1
    lines.append(f"RASTER_AFFINITY complete workers={threads} expected={threads} failures=0")
    return "\n".join(lines) + "\n"


def env_value(command, key):
    prefix = key + "="
    for item in command:
        if item.startswith(prefix):
            return item[len(prefix):]
    raise AssertionError(f"missing {key} in {command}")


class AffinityAndRunnerTests(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.pin_lib = Path(self.tmpdir.name) / "libpin_threads.so"
        self.pin_lib.write_bytes(b"fake-so")
        self.fake_bin = Path(self.tmpdir.name) / "bench"
        self.fake_bin.write_bytes(b"fake-bin")

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_bench_io_settings_defaults_and_valid_values(self):
        self.assertEqual(
            affinity.bench_io_settings({}),
            {"direct": False, "io_backend": "thread_pool"},
        )
        self.assertEqual(
            affinity.bench_io_settings({"RASTER_BENCH_DIRECT": "", "RASTER_BENCH_IO_BACKEND": ""}),
            {"direct": False, "io_backend": "thread_pool"},
        )
        self.assertEqual(
            affinity.bench_io_settings(
                {"RASTER_BENCH_DIRECT": "0", "RASTER_BENCH_IO_BACKEND": "thread_pool"}
            ),
            {"direct": False, "io_backend": "thread_pool"},
        )
        self.assertEqual(
            affinity.bench_io_settings(
                {"RASTER_BENCH_DIRECT": "1", "RASTER_BENCH_IO_BACKEND": "io_uring"}
            ),
            {"direct": True, "io_backend": "io_uring"},
        )

    def test_bench_io_settings_rejects_invalid_values(self):
        for bad in ("true", "yes", "2", " 1 "):
            with self.assertRaises(ValueError):
                affinity.bench_io_settings({"RASTER_BENCH_DIRECT": bad})
        for bad in ("aio", "uring", "io-uring", "sync"):
            with self.assertRaises(ValueError):
                affinity.bench_io_settings({"RASTER_BENCH_IO_BACKEND": bad})

    def test_rust_aux_threads_for_1_3_8_and_24_configs(self):
        with mock.patch.dict(os.environ, {"RASTER_BENCH_IO_BACKEND": "thread_pool"}, clear=False):
            self.assertEqual(affinity.rust_aux_threads(1, devices=1), 1)
            self.assertEqual(affinity.rust_aux_threads(1, devices=3), 3)
            self.assertEqual(affinity.rust_aux_threads(8, devices=1), 8)
            self.assertEqual(affinity.rust_aux_threads(8, devices=3), 24)
        with mock.patch.dict(os.environ, {"RASTER_BENCH_IO_BACKEND": "io_uring"}, clear=False):
            self.assertEqual(affinity.rust_aux_threads(1, devices=1), 1)
            self.assertEqual(affinity.rust_aux_threads(8, devices=1), 1)
            self.assertEqual(affinity.rust_aux_threads(1, devices=3), 3)
            self.assertEqual(affinity.rust_aux_threads(8, devices=3), 3)
        with self.assertRaises(ValueError):
            affinity.rust_aux_threads(0, devices=1, io_backend="thread_pool")
        with self.assertRaises(ValueError):
            affinity.rust_aux_threads(1, devices=0, io_backend="io_uring")

    def test_command_sets_worker_first_across_backends_and_aux_counts(self):
        base_env = {"RASTER_BENCH_PIN_LIBRARY": str(self.pin_lib)}
        with mock.patch.dict(os.environ, {**base_env, "RASTER_BENCH_IO_BACKEND": "thread_pool"}):
            cmd_rust_8 = affinity.command(self.fake_bin, ["read"], "rust", 4, io_threads=8)
            self.assertEqual(env_value(cmd_rust_8, "RASTER_BENCH_WORKER_FIRST"), "8")
            self.assertEqual(env_value(cmd_rust_8, "RASTER_BENCH_IO_THREADS"), "8")

            cmd_rust_24 = affinity.command(
                self.fake_bin, ["both"], "rust", 4, io_threads=8,
                worker_first=affinity.rust_aux_threads(8, devices=3),
            )
            self.assertEqual(env_value(cmd_rust_24, "RASTER_BENCH_WORKER_FIRST"), "24")
            self.assertEqual(env_value(cmd_rust_24, "RASTER_BENCH_IO_THREADS"), "8")

            cmd_cpp = affinity.command(self.fake_bin, ["read"], "cpp", 4, io_threads=8)
            self.assertEqual(env_value(cmd_cpp, "RASTER_BENCH_WORKER_FIRST"), "0")

        with mock.patch.dict(os.environ, {**base_env, "RASTER_BENCH_IO_BACKEND": "io_uring"}):
            cmd_uring_1 = affinity.command(self.fake_bin, ["read"], "rust", 4, io_threads=1)
            self.assertEqual(env_value(cmd_uring_1, "RASTER_BENCH_WORKER_FIRST"), "1")
            self.assertEqual(env_value(cmd_uring_1, "RASTER_BENCH_IO_THREADS"), "1")

            cmd_uring_f2 = affinity.command(
                self.fake_bin, ["both"], "rust", 4, io_threads=1,
                worker_first=affinity.rust_aux_threads(1, devices=3),
            )
            self.assertEqual(env_value(cmd_uring_f2, "RASTER_BENCH_WORKER_FIRST"), "3")
            self.assertEqual(env_value(cmd_uring_f2, "RASTER_BENCH_IO_THREADS"), "1")

            cmd_recover = affinity.command(self.fake_bin, ["recover"], "rust", 0, io_threads=1)
            self.assertEqual(env_value(cmd_recover, "RASTER_BENCH_WORKER_COUNT"), "0")
            self.assertEqual(env_value(cmd_recover, "RASTER_BENCH_WORKER_CPUS"), "")
            self.assertEqual(env_value(cmd_recover, "RASTER_BENCH_WORKER_FIRST"), "1")

    def test_verify_accepts_0_1_3_8_and_24_aux_threads(self):
        for aux_count in (0, 1, 3, 8, 24):
            for workers in (0, 1, 4):
                roles = affinity.verify(fake_stderr(workers, aux_count), workers)
                self.assertEqual(len(roles), 1 + aux_count + workers)
                aux_roles = [row for row in roles if row["role"] == "auxiliary"]
                self.assertEqual(len(aux_roles), aux_count)

    def test_verify_rejects_misplaced_aux_thread_and_errors(self):
        with self.assertRaises(RuntimeError):
            affinity.verify(fake_stderr(4, 3, aux_cpu=affinity.WORKERS[0]), 4)
        with self.assertRaises(RuntimeError):
            affinity.verify("RASTER_AFFINITY error=incomplete_worker_set\n", 4)

    def test_f2_screen_requires_explicit_workloads(self):
        with contextlib.redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit):
            f2_run.parse_args(["out", "cpp", "rust", "--cpu", "4", "--screen"])
        self.assertIn("--screen requires --workloads", err.getvalue())

    def test_f2_screen_and_confirmation_measure_only_the_selected_workload(self):
        root = Path(self.tmpdir.name)
        binary = str(self.fake_bin)
        info = dict(threads=1, requests=8192, pending=8192, checksum=2, elapsed_ns=40, p99_ns=8)
        for mode, extra, calls, pairs in [("screen", ["--screen"], 2, 1), ("summary", [], 14, 6)]:
            out = root / mode
            with mock.patch.object(f2_run.subprocess, "run") as run, mock.patch.dict(
                os.environ, {}, clear=True
            ), contextlib.redirect_stdout(io.StringIO()):
                run.return_value.stdout = json.dumps(info)
                run.return_value.stderr = ""
                f2_run.main([
                    str(out), binary, binary, "--cpu", "4", "--log-root", str(root),
                    "--workloads", "rmw", *extra,
                ])
            self.assertEqual(run.call_count, calls)
            self.assertTrue(all("rmw" in call.args[0] for call in run.call_args_list))
            results = json.loads((out / f"{mode}.json").read_text())
            self.assertEqual(list(results), ["rmw"])
            self.assertEqual(len(results["rmw"]["pairs"]), pairs)
            self.assertEqual((out / "summary.json").exists(), mode == "summary")

    def test_f2_build_command_aux_counts(self):
        base_env = {"RASTER_BENCH_PIN_LIBRARY": str(self.pin_lib)}
        for backend, io_threads, expected_rust_aux in (
            ("thread_pool", 8, "24"),
            ("thread_pool", 1, "3"),
            ("io_uring", 1, "3"),
        ):
            with mock.patch.dict(os.environ, {**base_env, "RASTER_BENCH_IO_BACKEND": backend}):
                args, cpu_spec, _ = f2_run.parse_args([
                    str(Path(self.tmpdir.name) / "out"),
                    str(self.fake_bin),
                    str(self.fake_bin),
                    "--pin",
                    "--threads", "4",
                    "--rust-io-threads", str(io_threads),
                ])
                rust_cmd, _, rust_workers = f2_run.build_command(
                    args, self.fake_bin, "rust", "both", self.tmpdir.name, 8192, cpu_spec
                )
                cpp_cmd, _, cpp_workers = f2_run.build_command(
                    args, self.fake_bin, "cpp", "both", self.tmpdir.name, 8192, cpu_spec
                )
                self.assertEqual(rust_workers, 4)
                self.assertEqual(cpp_workers, 4)
                self.assertEqual(env_value(rust_cmd, "RASTER_BENCH_WORKER_FIRST"), expected_rust_aux)
                self.assertEqual(env_value(rust_cmd, "RASTER_BENCH_IO_THREADS"), str(io_threads))
                self.assertEqual(env_value(cpp_cmd, "RASTER_BENCH_WORKER_FIRST"), "1")

    def test_f2_run_rejects_mismatched_io_uring_threads(self):
        out = str(Path(self.tmpdir.name) / "out")
        b = str(self.fake_bin)
        with mock.patch.dict(
            os.environ,
            {
                "RASTER_BENCH_PIN_LIBRARY": str(self.pin_lib),
                "RASTER_BENCH_IO_BACKEND": "io_uring",
                "RASTER_BENCH_DIRECT": "1",
            },
        ):
            args, _, io_settings = f2_run.parse_args(
                [out, b, b, "--pin", "--threads", "4", "--rust-io-threads", "1"]
            )
            self.assertEqual(args.rust_io_threads, 1)
            self.assertEqual(io_settings, {"direct": True, "io_backend": "io_uring"})
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    f2_run.parse_args(
                        [out, b, b, "--pin", "--threads", "4", "--rust-io-threads", "8"]
                    )

    def test_fixed_selects_only_exact_summary_cases(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            for mode, count in (("memory", 18), ("disk", 8), ("compact", 1)):
                args = [mode, "out", "cpp", "rust", "--pair"]
                all_cases = fixed_run.parse_args(args)[0].cases
                self.assertEqual(len(all_cases), count)
                for case in all_cases:
                    name = "/".join(map(str, case))
                    selected = fixed_run.parse_args([*args, "--case", name])[0].cases
                    self.assertEqual(selected, [case])
            args = ["disk", "out", "cpp", "rust", "--pair"]
            chosen = fixed_run.parse_args([*args, "--case", "rmw/0/1", "--case", "hotread/256/4"])
            self.assertEqual(chosen[0].cases, [("rmw", 0, 1), ("hotread", 256, 4)])
            for name in ("read", "read/0/2", "read/uniform/1"):
                with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
                    fixed_run.parse_args([*args, "--case", name])

    def test_fixed_run_cli_validation(self):
        out = str(Path(self.tmpdir.name) / "out")
        b = str(self.fake_bin)
        with mock.patch.dict(os.environ, {"RASTER_BENCH_IO_BACKEND": "io_uring", "RASTER_BENCH_DIRECT": "1"}):
            args, io_settings = fixed_run.parse_args(
                ["disk", out, b, b, "--pair", "--p99-gate", "--rust-io-threads", "1", "--count", "65536"]
            )
            self.assertTrue(args.pair)
            self.assertTrue(args.p99_gate)
            self.assertEqual(args.count, 65536)
            self.assertEqual(io_settings, {"direct": True, "io_backend": "io_uring"})
            args_compact, _ = fixed_run.parse_args(
                ["compact", out, b, b, "--pair", "--p99-gate", "--rust-io-threads", "1"]
            )
            self.assertEqual(args_compact.mode, "compact")
            self.assertEqual(args_compact.count, fixed_run.COUNT)
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    fixed_run.parse_args(["disk", out, b, b, "--pair", "--rust-io-threads", "8"])
                with self.assertRaises(SystemExit):
                    fixed_run.parse_args(["disk", out, b, b, b, "--pair", "--rust-io-threads", "1"])
                with self.assertRaises(SystemExit):
                    fixed_run.parse_args(["disk", out, b, b, "--pair", "--rust-io-threads", "1", "--count", "10"])
        with mock.patch.dict(os.environ, {"RASTER_BENCH_IO_BACKEND": "thread_pool"}):
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    fixed_run.parse_args(["disk", out, b, b])

    def test_varlen_selects_an_exact_summary_case(self):
        both = varlen_run.select_cases(None)
        self.assertEqual(len(both), 12)
        self.assertEqual(both, varlen_run.select_cases("resident") + varlen_run.select_cases("disk"))
        for scene, keys, op, threads in both:
            case = f"{scene}/{op}/{threads}"
            self.assertEqual(varlen_run.select_cases(case), [(scene, keys, op, threads)])
        for invalid in ("resident/read", "disk/read/2", "disk/unknown/1"):
            with self.assertRaises(SystemExit):
                varlen_run.select_cases(invalid)

    def test_varlen_run_rejects_mismatched_io_uring_threads(self):
        out = str(Path(self.tmpdir.name) / "out")
        b = str(self.fake_bin)
        with mock.patch.dict(os.environ, {"RASTER_BENCH_IO_BACKEND": "io_uring", "RASTER_BENCH_DIRECT": "1"}):
            with self.assertRaises(SystemExit):
                varlen_run.parse_args([out, b, b, self.tmpdir.name, "disk", "8"])
            parsed = varlen_run.parse_args([out, b, b, self.tmpdir.name, "disk", "1"])
            self.assertEqual(parsed[5], 1)
            self.assertEqual(parsed[6], varlen_run.DEFAULT_COUNT)
            self.assertEqual(parsed[7], {"direct": True, "io_backend": "io_uring"})
            parsed_arg = varlen_run.parse_args([out, b, b, self.tmpdir.name, "disk", "1", "65536"])
            self.assertEqual(parsed_arg[6], 65536)
            with self.assertRaises(SystemExit):
                varlen_run.parse_args([out, b, b, self.tmpdir.name, "disk", "1", "7"])
        with mock.patch.dict(
            os.environ,
            {"RASTER_BENCH_IO_BACKEND": "io_uring", "RASTER_BENCH_DIRECT": "1", "RASTER_BENCH_COUNT": "32768"},
        ):
            parsed_env = varlen_run.parse_args([out, b, b, self.tmpdir.name, "disk", "1"])
            self.assertEqual(parsed_env[6], 32768)

    def test_checkpoint_run_pair_validation(self):
        out = str(Path(self.tmpdir.name) / "out")
        b = str(self.fake_bin)
        with mock.patch.dict(os.environ, {"RASTER_BENCH_IO_BACKEND": "io_uring", "RASTER_BENCH_DIRECT": "1"}):
            args, io_settings = checkpoint_run.parse_args(
                ["pair", out, b, "--cpp", b, "--rust-io-threads", "1", "--rounds", "6"]
            )
            self.assertEqual(args.mode, "pair")
            self.assertEqual(args.rounds, 6)
            self.assertEqual(io_settings, {"direct": True, "io_backend": "io_uring"})
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    checkpoint_run.parse_args(["pair", out, b, "--rust-io-threads", "1"])
                with self.assertRaises(SystemExit):
                    checkpoint_run.parse_args(["pair", out, b, "--cpp", b, "--rust-io-threads", "8"])
                with self.assertRaises(SystemExit):
                    checkpoint_run.parse_args(
                        ["pair", out, b, "--cpp", b, "--rust-io-threads", "1", "--rounds", "5"]
                    )


if __name__ == "__main__":
    unittest.main()
