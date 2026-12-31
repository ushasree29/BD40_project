#!/usr/bin/env python3
"""Build the Scala application and benchmark it with one Spark process per attempt."""
import argparse
import csv
import json
import math
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic

ROOT = Path(__file__).resolve().parents[1]
JAR = ROOT / "out" / "bd40.jar"
MODES = ("baseline", "fixed", "adaptive", "rebalance", "full")
ALL_MODES = MODES + ("sketch", "sketch-full")
ALGOS = ("pagerank", "cc", "sssp")
APP_FIELDS = (
    "success iterations total_s mean_iter_s peak_heap_mb shuffle_mb checkpoints partitioner "
    "checksum error shuffle_read_mb max_lineage_age vertices edges setup_s result "
    "partition_search_s partition_search_write_mb"
).split()
RUN_FIELDS = ["input", "algo", "mode", "repeat", *APP_FIELDS, "wall_s", "log"]
KEY_FIELDS = ["input", "algo", "mode", "repeat"]
STEP_FIELDS = "iteration elapsed_s checkpoint checkpoint_s lineage_age changed_vertices".split()
PARTITION_FIELDS = "strategy skew replication measurement".split()


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return number


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", nargs="+", default=["grid:16", "rmat:2048:16000"])
    parser.add_argument("--algos", nargs="+", choices=ALGOS, default=ALGOS)
    parser.add_argument("--modes", nargs="+", choices=ALL_MODES, default=MODES)
    parser.add_argument("--repeats", type=positive, default=2)
    parser.add_argument("--iters", type=positive, default=20, help="PageRank iteration count")
    parser.add_argument("--max-iters", type=positive, default=500, help="CC and SSSP convergence cap")
    parser.add_argument("--parts", type=positive, default=4)
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--memory", default="2g", help="Spark driver heap")
    parser.add_argument("--executor-memory", help="Spark executor heap for cluster runs")
    parser.add_argument("--timeout", type=positive, default=1800, help="per-attempt wall limit in seconds")
    parser.add_argument("--ckdir", help="checkpoint root, e.g. hdfs:///user/me/bd40-checkpoints")
    parser.add_argument("--fixed-interval", type=positive, default=5)
    parser.add_argument("--min-gap", type=positive, default=3)
    parser.add_argument("--max-depth", type=positive, default=15)
    parser.add_argument("--budget", type=float, default=0.2)
    parser.add_argument("--min-gain", type=float, default=0.05,
                        help="minimum relative partition-score improvement for sketch modes")
    parser.add_argument("--source", type=int, help="SSSP source (default: minimum vertex ID)")
    parser.add_argument("--out", type=Path, default=ROOT / "results" / "local" / "results.csv")
    parser.add_argument("--allow-failures", action="store_true", help="record expected timeouts or caps")
    args = parser.parse_args()
    args.local = args.master == "local" or args.master.startswith("local[")
    if not args.local and not args.ckdir and set(args.modes) & {"fixed", "adaptive", "full", "sketch-full"}:
        parser.error("cluster checkpoint modes require --ckdir on a shared filesystem")
    if not 0 < args.budget <= 1 or args.max_depth < args.min_gap:
        parser.error("require 0 < budget <= 1 and max-depth >= min-gap")
    if not 0 <= args.min_gain < 1:
        parser.error("require 0 <= min-gain < 1")
    if os.name == "nt":
        parser.error("use Ubuntu/WSL on Windows (see README.md)")
    return args


def build(spark_home):
    JAR.parent.mkdir(parents=True, exist_ok=True)
    classpath = str(spark_home / "jars" / "*")
    with TemporaryDirectory(prefix="build-", dir=JAR.parent) as work:
        target = Path(work) / JAR.name
        subprocess.run(
            ["java", "-cp", classpath, "scala.tools.nsc.Main", "-classpath", classpath,
             "-d", str(target), str(ROOT / "src" / "AdaptiveGraphX.scala")],
            check=True,
        )
        target.replace(JAR)


def run_attempt(args, spark_home, log, checkpoint, key):
    algo = key["algo"]
    command = [str(spark_home / "bin" / "spark-submit"), "--master", args.master,
               "--driver-memory", args.memory, "--conf", "spark.ui.enabled=false"]
    if args.executor_memory:
        command += ["--executor-memory", args.executor_memory]
    command += ["--class", "AdaptiveGraphX", str(JAR),
                "--input", key["input"], "--algo", algo, "--mode", key["mode"],
                "--iters", str(args.iters if algo == "pagerank" else args.max_iters),
                "--parts", str(args.parts), "--ckdir", args.ckdir or checkpoint,
                "--k", str(args.fixed_interval), "--mingap", str(args.min_gap),
                "--maxdepth", str(args.max_depth), "--budget", str(args.budget),
                "--min-gain", str(args.min_gain)]
    if args.source is not None and algo == "sssp":
        command += ["--source", str(args.source)]
    env = {**os.environ, "SPARK_HOME": str(spark_home)}
    if args.local:
        env.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    start = monotonic()
    failure = ""
    with log.open("w", encoding="utf-8") as output:
        try:
            process = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT,
                                     env=env, timeout=args.timeout)
            if process.returncode:
                failure = f"SparkExit({process.returncode})"
        except subprocess.TimeoutExpired:
            failure = "Timeout"
        except OSError as error:
            output.write(f"{error}\n")
            failure = type(error).__name__
    wall = monotonic() - start

    row = {}
    iterations = []
    partitions = []
    fatal = ""
    with log.open(encoding="utf-8", errors="replace") as output:
        for line in output:
            tag, *data = line.strip().split(",")
            if tag == "RESULT" and len(data) == len(APP_FIELDS):
                row = dict(zip(APP_FIELDS, data))
            elif tag == "ITER" and len(data) == len(STEP_FIELDS):
                iterations.append(dict(zip(STEP_FIELDS, data)))
            elif tag in {"PARTITIONER", "PARTITION_ESTIMATE"} and len(data) == len(PARTITION_FIELDS) - 1:
                measurement = "estimated" if tag == "PARTITION_ESTIMATE" else "measured"
                partitions.append(dict(zip(PARTITION_FIELDS, [*data, measurement])))
            elif match := re.search(r"java\.lang\.(OutOfMemoryError|StackOverflowError)", line):
                fatal = match.group(1)
    if failure or not row:
        row.update(success="false", error=failure or "MissingResult")
    if row["success"] == "false":
        row.setdefault("iterations", len(iterations))
        if fatal and failure != "Timeout":
            row["error"] = fatal
    return {**key, **row, "wall_s": round(wall, 3)}, iterations, partitions


def matches(reference, row):
    if row["algo"] != "pagerank":
        return all(reference[field] == row[field] for field in ("checksum", "result"))
    return all(math.isclose(float(reference[field]), float(row[field]), rel_tol=1e-9, abs_tol=1e-10)
               for field in ("checksum", "result"))


def main():
    args = parse_args()
    try:
        import pyspark
    except ImportError as error:
        raise SystemExit("Install the project dependencies from requirements.txt.") from error
    spark_home = Path(pyspark.__file__).parent
    build(spark_home)

    out = args.out.resolve()
    out.parent.mkdir(parents=True, exist_ok=True)
    logs = out.with_name(f"{out.stem}_logs")
    logs.mkdir(exist_ok=True)
    config = {**vars(args), "out": str(out), "spark_version": pyspark.__version__}
    out.with_suffix(".json").write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
    steps = out.with_name(f"{out.stem}_iterations.csv")
    partitions = out.with_name(f"{out.stem}_partitions.csv")
    failures = 0
    mismatches = 0
    attempt = 0
    with out.open("w", newline="", encoding="utf-8") as runs_file, \
         steps.open("w", newline="", encoding="utf-8") as steps_file, \
         partitions.open("w", newline="", encoding="utf-8") as partitions_file:
        writer = csv.DictWriter(runs_file, RUN_FIELDS)
        step_writer = csv.DictWriter(steps_file, KEY_FIELDS + STEP_FIELDS)
        part_writer = csv.DictWriter(partitions_file, KEY_FIELDS + PARTITION_FIELDS)
        for table in (writer, step_writer, part_writer):
            table.writeheader()
        for inp in args.inputs:
            for algo in args.algos:
                reference = None
                for repeat in range(args.repeats):
                    offset = repeat % len(args.modes)
                    modes = args.modes[offset:] + args.modes[:offset]
                    for mode in modes:
                        attempt += 1
                        key = {"input": inp, "algo": algo, "mode": mode, "repeat": repeat + 1}
                        log = logs / f"{attempt:04d}-{algo}-{mode}.log"
                        with TemporaryDirectory(prefix="bd40-checkpoint-") as checkpoint:
                            row, trace, candidates = run_attempt(args, spark_home, log, checkpoint, key)
                        if row["success"] == "true":
                            if reference is None:
                                reference = row
                            elif not matches(reference, row):
                                row.update(success="false", error="OutputMismatch")
                                mismatches += 1
                        failures += int(row["success"] == "false")
                        row["log"] = str(log.relative_to(out.parent))
                        writer.writerow(row)
                        step_writer.writerows({**key, **record} for record in trace)
                        part_writer.writerows({**key, **record} for record in candidates)
                        for output in (runs_file, steps_file, partitions_file):
                            output.flush()
                        status = row["error"] or "OK"
                        print(f"{attempt:03d} {inp} {algo} {mode}: {status} "
                              f"({row['iterations']} iterations, {row['wall_s']:.1f} s wall)", flush=True)
    print(f"{attempt - failures}/{attempt} successful attempts. Results: {out}", flush=True)
    return int(bool(mismatches or (failures and not args.allow_failures)))


if __name__ == "__main__":
    raise SystemExit(main())
