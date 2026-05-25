#!/usr/bin/env python3
"""
driver.py  –  MapReduce Pipeline Orchestrator
=============================================
Executes all six MapReduce jobs sequentially using Hadoop Streaming.
Each job's HDFS output directory becomes the input of the next relevant job.

Pipeline Architecture (fan-out after Job 2)
-------------------------------------------

    [HDFS raw WET data]
           │
       ┌───▼───┐
       │  Job1 │  Text Extraction & Cleaning  → /pipeline/job1_out
       └───┬───┘
       ┌───▼───┐
       │  Job2 │  Word Count Aggregation       → /pipeline/job2_out
       └───┬───┘
           │  ────────────────────────────────────────────────────
           ├──► Job3  Word Length Statistics   → /pipeline/job3_out
           ├──► Job4  Alphabet Distribution    → /pipeline/job4_out
           └──► Job5  Top-N Frequent Words     → /pipeline/job5_out
                         │
                     ┌───▼───┐
                     │  Job6 │  Filtered Final Ranking → /pipeline/job6_out
                     └───────┘

Jobs 3, 4, and 5 each receive the word-count output of Job 2 and perform
independent analytical computations in parallel branches.  Job 6 uses
Job 5's top-N output as its input to produce the final ranked summary.

Usage
-----
    python driver.py [--input HDFS_PATH] [--output-prefix HDFS_PATH]
                     [--top-n N] [--num-reducers R] [--dry-run]

Arguments (all optional – sensible defaults provided)
------------------------------------------------------
  --input          HDFS path containing the uploaded WET files.
                   Default: /pipeline/input
  --output-prefix  HDFS parent directory for all job outputs.
                   Default: /pipeline
  --top-n          Number of top words for Job 5/6.  Default: 1000
  --num-reducers   Number of Reduce tasks per job.  Default: 4
  --dry-run        Print commands without executing them.

Environment variables
---------------------
  HADOOP_STREAMING_JAR  – path to hadoop-streaming JAR.
                          Auto-detected from $HADOOP_HOME/share/... if unset.
  HADOOP_HOME           – root of Hadoop installation.
  TOP_N                 – override --top-n.

PEP 8 compliance: line length ≤ 99.
"""

import argparse
import logging
import os
import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

# ---------------------------------------------------------------------------
# Paths (resolved before logging so the log file path is available)
# ---------------------------------------------------------------------------
_SCRIPT_DIR   = Path(__file__).resolve().parent
_PIPELINE_DIR = _SCRIPT_DIR.parent
_MAPPERS_DIR  = _PIPELINE_DIR / "mappers"
_REDUCERS_DIR = _PIPELINE_DIR / "reducers"
_UTILS_DIR    = _PIPELINE_DIR / "utils"
_LOGS_DIR     = _PIPELINE_DIR / "logs"
_LOGS_DIR.mkdir(exist_ok=True)

# Timestamped log file for this driver run
_RUN_TS  = datetime.now().strftime("%Y%m%d_%H%M%S")
_LOG_FILE = _LOGS_DIR / f"pipeline_run_{_RUN_TS}.log"

# ---------------------------------------------------------------------------
# Logging – writes to BOTH stdout (live view) AND a timestamped log file
# ---------------------------------------------------------------------------
_log_fmt     = "%(asctime)s  [DRIVER]  %(levelname)s  %(message)s"
_log_datefmt = "%Y-%m-%d %H:%M:%S"

logging.basicConfig(
    level=logging.INFO,
    format=_log_fmt,
    datefmt=_log_datefmt,
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(str(_LOG_FILE), mode="w", encoding="utf-8"),
    ],
)
logger = logging.getLogger("driver")
logger.info("Log file: %s", _LOG_FILE)


def find_streaming_jar() -> str:
    """
    Locate the Hadoop Streaming JAR.

    Search order:
      1. HADOOP_STREAMING_JAR environment variable.
      2. $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar
      3. Common hard-coded fallback path.

    Raises FileNotFoundError if the JAR cannot be found.
    """
    env_jar = os.environ.get("HADOOP_STREAMING_JAR")
    if env_jar and Path(env_jar).is_file():
        return env_jar

    hadoop_home = os.environ.get("HADOOP_HOME", "/usr/local/hadoop-3.4.2")
    search_glob = (
        Path(hadoop_home) / "share" / "hadoop" / "tools" / "lib"
    ).glob("hadoop-streaming-*.jar")

    candidates = [p for p in search_glob if "sources" not in p.name and "tests" not in p.name]
    if candidates:
        return str(candidates[0])

    raise FileNotFoundError(
        "Cannot locate Hadoop Streaming JAR.  "
        "Set HADOOP_STREAMING_JAR environment variable."
    )


def hdfs_rm(path: str, dry_run: bool = False) -> None:
    """Remove an HDFS directory (ignore errors if it does not exist)."""
    cmd = ["hdfs", "dfs", "-rm", "-r", "-f", path]
    if dry_run:
        logger.info("[DRY-RUN] %s", " ".join(cmd))
        return
    subprocess.run(cmd, capture_output=True)  # Ignore errors


def hdfs_mkdir(path: str, dry_run: bool = False) -> None:
    """Create an HDFS directory (including parents)."""
    cmd = ["hdfs", "dfs", "-mkdir", "-p", path]
    if dry_run:
        logger.info("[DRY-RUN] %s", " ".join(cmd))
        return
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        logger.warning("hdfs mkdir warning: %s", result.stderr.strip())


def run_mr_job(
    job_number: int,
    job_name: str,
    input_path: str,
    output_path: str,
    mapper_script: Path,
    reducer_script: Path,
    streaming_jar: str,
    num_reducers: int,
    extra_env: dict = None,
    dry_run: bool = False,
) -> float:
    """
    Submit one Hadoop Streaming MapReduce job and wait for completion.

    Parameters
    ----------
    job_number     : int    – display index (1–6)
    job_name       : str    – human-readable job label
    input_path     : str    – HDFS input path for this job
    output_path    : str    – HDFS output path for this job (must not exist)
    mapper_script  : Path   – absolute path to Python mapper script
    reducer_script : Path   – absolute path to Python reducer script
    streaming_jar  : str    – path to hadoop-streaming JAR
    num_reducers   : int    – number of reduce tasks
    extra_env      : dict   – additional -cmdenv KEY=VALUE entries
    dry_run        : bool   – print command without executing

    Returns
    -------
    float  – elapsed wall-clock time in seconds (0.0 for dry-run)

    Raises
    ------
    RuntimeError  – if the Hadoop job exits with a non-zero status code
    """
    logger.info("=" * 70)
    logger.info(
        "JOB %d / 6  ─  %s",
        job_number,
        job_name,
    )
    logger.info("  Input  : %s", input_path)
    logger.info("  Output : %s", output_path)
    logger.info("=" * 70)

    # -----------------------------------------------------------------------
    # Build the comma-separated -files list.
    #
    # Hadoop Streaming 3.x requires a SINGLE -files flag with a
    # comma-separated list of paths.  Multiple separate -files flags cause
    # only the last entry to be distributed to worker nodes.
    #
    # We distribute: mapper, reducer, and all utils/*.py files EXCEPT
    # __init__.py (which can confuse Python's import system on workers).
    # -----------------------------------------------------------------------
    utils_files = [
        f for f in _UTILS_DIR.glob("*.py")
        if f.name != "__init__.py"
    ]
    distributed_files = (
        [str(mapper_script), str(reducer_script)]
        + [str(f) for f in utils_files]
    )
    files_csv = ",".join(distributed_files)  # single comma-separated string

    # Hadoop Streaming command
    cmd = [
        "hadoop", "jar", streaming_jar,
        "-D", f"mapreduce.job.name=Job{job_number}_{job_name.replace(' ', '_')}",
        "-D", f"mapreduce.job.reduces={num_reducers}",
        # Memory settings for large intermediate data
        "-D", "mapreduce.map.memory.mb=1024",
        "-D", "mapreduce.reduce.memory.mb=2048",
        "-D", "mapreduce.map.java.opts=-Xmx896m",
        "-D", "mapreduce.reduce.java.opts=-Xmx1792m",
        # Gzip-compress intermediate map output to save disk space
        "-D", "mapreduce.map.output.compress=true",
        "-D", "mapreduce.map.output.compress.codec=org.apache.hadoop.io.compress.GzipCodec",
    ]

    # Single -files flag MUST come before streaming-specific options
    # (-cmdenv, -input, etc.) — it is a generic option and Hadoop stops
    # parsing generic options once it sees the first streaming option.
    cmd += ["-files", files_csv]

    # Add extra environment variables (e.g., TOP_N) — streaming option
    if extra_env:
        for key, val in extra_env.items():
            cmd += ["-cmdenv", f"{key}={val}"]

    # Input, output, mapper, reducer
    cmd += [
        "-input",   input_path,
        "-output",  output_path,
        "-mapper",  f"python3 {mapper_script.name}",
        "-reducer", f"python3 {reducer_script.name}",
    ]

    if dry_run:
        logger.info("[DRY-RUN] Files to distribute: %s", files_csv)
        logger.info("[DRY-RUN] Command:\n  %s", "\n  ".join(cmd))
        return 0.0

    # Remove output dir if it already exists (idempotent re-runs)
    hdfs_rm(output_path)

    start_time = time.time()
    logger.info("Submitting job to Hadoop …")
    logger.info("Distributing files: %s", files_csv)

    # Per-job log file: captures raw Hadoop stdout+stderr for debugging
    job_log_path = _LOGS_DIR / f"job{job_number}_{_RUN_TS}.log"
    logger.info("Per-job log: %s", job_log_path)

    result = subprocess.run(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,   # Merge stderr into stdout for unified log
        text=True,
    )
    elapsed = time.time() - start_time

    # Write raw Hadoop output to the per-job log file
    with open(job_log_path, "w", encoding="utf-8") as jlf:
        jlf.write(f"Job {job_number}: {job_name}\n")
        jlf.write(f"Command: {' '.join(cmd)}\n")
        jlf.write(f"Exit code: {result.returncode}\n")
        jlf.write(f"Elapsed: {elapsed:.1f}s\n")
        jlf.write("-" * 70 + "\n")
        jlf.write(result.stdout)

    # Also stream job output to the main pipeline logger
    for line in result.stdout.splitlines():
        logger.info("  [hadoop] %s", line)

    if result.returncode != 0:
        raise RuntimeError(
            f"Job {job_number} ({job_name}) FAILED "
            f"with exit code {result.returncode}.  "
            f"See log: {job_log_path}"
        )

    logger.info(
        "Job %d completed successfully in %.1f seconds (%.1f minutes).",
        job_number,
        elapsed,
        elapsed / 60,
    )
    return elapsed


def collect_yarn_logs(job_number: int, run_ts: str) -> None:
    """
    Collect YARN container logs (mapper/reducer stderr) for the most recently
    completed application and save them to the logs directory.

    Uses ``yarn application -list -appStates FINISHED,FAILED`` to find the
    latest application ID, then ``yarn logs -applicationId`` to dump all
    container output.  Errors are silently ignored so they never block the
    pipeline.

    Parameters
    ----------
    job_number : int   – pipeline job index (1–6), used in the filename
    run_ts     : str   – timestamp string for filename uniqueness
    """
    try:
        # Get the most recent application ID
        app_list = subprocess.run(
            ["yarn", "application", "-list", "-appStates", "FINISHED,FAILED,RUNNING"],
            capture_output=True, text=True, timeout=30,
        )
        app_ids = re.findall(r"application_[\d_]+", app_list.stdout)
        if not app_ids:
            # Also check user log directory directly
            userlog_dir = (
                Path(os.environ.get("HADOOP_HOME", "/usr/local/hadoop-3.4.2"))
                / "logs" / "userlogs"
            )
            if userlog_dir.is_dir():
                app_dirs = sorted(userlog_dir.iterdir(), key=lambda p: p.stat().st_mtime)
                if app_dirs:
                    app_ids = [app_dirs[-1].name]  # most recently modified

        if not app_ids:
            logger.warning("Could not find YARN application ID for log collection.")
            return

        app_id = app_ids[-1]  # last = most recent
        out_path = _LOGS_DIR / f"yarn_job{job_number}_{app_id}_{run_ts}.log"

        logger.info("Collecting YARN container logs for %s → %s", app_id, out_path)
        result = subprocess.run(
            ["yarn", "logs", "-applicationId", app_id],
            capture_output=True, text=True, timeout=120,
        )
        with open(out_path, "w", encoding="utf-8", errors="replace") as lf:
            lf.write(result.stdout)
            if result.stderr:
                lf.write("\n--- STDERR ---\n")
                lf.write(result.stderr)
        logger.info("YARN logs written (%d bytes)", out_path.stat().st_size)
    except Exception as exc:  # noqa: BLE001  (broad catch intentional)
        logger.warning("YARN log collection failed (non-fatal): %s", exc)


def fetch_sample_output(hdfs_path: str, n_lines: int = 20) -> None:
    """Print the first n_lines of an HDFS output directory to stdout."""
    logger.info("Sample output from %s:", hdfs_path)
    cmd = ["hdfs", "dfs", "-cat", f"{hdfs_path}/part-*"]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode == 0:
        lines = result.stdout.splitlines()[:n_lines]
        for line in lines:
            print(f"    {line}")
    else:
        logger.warning("Could not read sample output: %s", result.stderr.strip())


def _hdfs_rm(hdfs_path: str) -> None:
    """Delete an HDFS directory, logging success or failure (never raises)."""
    try:
        result = subprocess.run(
            ["hdfs", "dfs", "-rm", "-r", "-f", hdfs_path],
            capture_output=True, text=True, timeout=120,
        )
        if result.returncode == 0:
            logger.info("Deleted HDFS path: %s", hdfs_path)
        else:
            logger.warning("Could not delete %s: %s", hdfs_path, result.stderr.strip())
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not delete %s: %s", hdfs_path, exc)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def build_arg_parser() -> argparse.ArgumentParser:
    """Return the CLI argument parser for the driver."""
    parser = argparse.ArgumentParser(
        description="Run the 6-job Big Data Analytics MapReduce Pipeline.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--input",
        default="/pipeline/input",
        help="HDFS input path containing the WET files.",
    )
    parser.add_argument(
        "--output-prefix",
        default="/pipeline",
        help="HDFS parent directory for all intermediate and final outputs.",
    )
    parser.add_argument(
        "--top-n",
        type=int,
        default=1000,
        help="Number of top words to select in Job 5/6.",
    )
    parser.add_argument(
        "--num-reducers",
        type=int,
        default=4,
        help="Number of Reduce tasks per job.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print Hadoop commands without executing them.",
    )
    parser.add_argument(
        "--start-from-job",
        type=int,
        default=1,
        choices=range(1, 7),
        metavar="[1-6]",
        help="Resume pipeline from this job number (1–6).",
    )
    return parser


def main() -> None:
    """
    Entry point for the pipeline driver.

    Validates prerequisite paths, then executes all six MapReduce jobs
    sequentially, logging timing and sample outputs.
    """
    args = build_arg_parser().parse_args()

    # Resolve the Hadoop Streaming JAR
    try:
        streaming_jar = find_streaming_jar()
    except FileNotFoundError as exc:
        logger.error("%s", exc)
        sys.exit(1)

    logger.info("Hadoop Streaming JAR : %s", streaming_jar)
    logger.info("HDFS input           : %s", args.input)
    logger.info("HDFS output prefix   : %s", args.output_prefix)
    logger.info("Top-N                : %d", args.top_n)
    logger.info("Num reducers         : %d", args.num_reducers)
    logger.info("Starting from job    : %d", args.start_from_job)
    logger.info("Dry run              : %s", args.dry_run)

    # -----------------------------------------------------------------------
    # HDFS path definitions
    # -----------------------------------------------------------------------
    p         = args.output_prefix
    job1_out  = f"{p}/job1_out"
    job2_out  = f"{p}/job2_out"
    job3_out  = f"{p}/job3_out"
    job4_out  = f"{p}/job4_out"
    job5_out  = f"{p}/job5_out"
    job6_out  = f"{p}/job6_out"

    top_n_env = {"TOP_N": str(args.top_n)}

    # -----------------------------------------------------------------------
    # Job definitions: (job_number, name, input, output, mapper, reducer, env)
    # -----------------------------------------------------------------------
    jobs = [
        (
            1, "Text Extraction and Cleaning",
            args.input, job1_out,
            _MAPPERS_DIR  / "mapper1_clean.py",
            _REDUCERS_DIR / "reducer1_clean.py",
            {},
        ),
        (
            2, "Word Count Aggregation",
            job1_out, job2_out,
            _MAPPERS_DIR  / "mapper2_wordcount.py",
            _REDUCERS_DIR / "reducer2_wordcount.py",
            {},
        ),
        (
            3, "Word Length Statistics",
            job2_out, job3_out,
            _MAPPERS_DIR  / "mapper3_wordlen.py",
            _REDUCERS_DIR / "reducer3_wordlen.py",
            {},
        ),
        (
            4, "Alphabet Distribution Analysis",
            job2_out, job4_out,              # <── reads Job 2 output (fan-out)
            _MAPPERS_DIR  / "mapper4_alphabet.py",
            _REDUCERS_DIR / "reducer4_alphabet.py",
            {},
        ),
        (
            5, "Top-N Frequent Words Identification",
            job2_out, job5_out,              # <── reads Job 2 output (fan-out)
            _MAPPERS_DIR  / "mapper5_topn.py",
            _REDUCERS_DIR / "reducer5_topn.py",
            top_n_env,
        ),
        (
            6, "Final Filtered Ranking",
            job5_out, job6_out,
            _MAPPERS_DIR  / "mapper6_filter.py",
            _REDUCERS_DIR / "reducer6_filter.py",
            {},
        ),
    ]

    # -----------------------------------------------------------------------
    # Execute pipeline
    # -----------------------------------------------------------------------
    pipeline_start = time.time()
    timings: dict  = {}

    for (
        job_num, job_name, in_path, out_path,
        mapper, reducer, env
    ) in jobs:

        if job_num < args.start_from_job:
            logger.info("Skipping Job %d (%s) – resuming from Job %d",
                        job_num, job_name, args.start_from_job)
            continue

        try:
            elapsed = run_mr_job(
                job_number     = job_num,
                job_name       = job_name,
                input_path     = in_path,
                output_path    = out_path,
                mapper_script  = mapper,
                reducer_script = reducer,
                streaming_jar  = streaming_jar,
                num_reducers   = args.num_reducers,
                extra_env      = env,
                dry_run        = args.dry_run,
            )
            timings[job_num] = elapsed

            if not args.dry_run:
                # Collect YARN container logs (mapper/reducer stderr)
                collect_yarn_logs(job_num, _RUN_TS)
                # Print a short sample of the job's output
                fetch_sample_output(out_path)

                # ── Intermediate HDFS cleanup to conserve disk space ───────
                # job1_out (~16 GB) is only needed by Job 2; safe to delete
                # after Job 2 succeeds.
                # job2_out is needed by Jobs 3, 4, 5 (fan-out); safe to delete
                # after Job 5 (the last fan-out consumer) succeeds.
                if job_num == 2:
                    logger.info("Cleaning up job1_out from HDFS to free disk space …")
                    _hdfs_rm(job1_out)
                elif job_num == 5:
                    logger.info("Cleaning up job2_out from HDFS to free disk space …")
                    _hdfs_rm(job2_out)

        except RuntimeError as exc:
            # Still try to collect logs on failure for debugging
            if not args.dry_run:
                collect_yarn_logs(job_num, _RUN_TS)
            logger.error("PIPELINE ABORTED: %s", exc)
            sys.exit(1)

    pipeline_elapsed = time.time() - pipeline_start

    # -----------------------------------------------------------------------
    # Summary report
    # -----------------------------------------------------------------------
    logger.info("")
    logger.info("═" * 70)
    logger.info("PIPELINE COMPLETE")
    logger.info("═" * 70)
    for job_num, elapsed in sorted(timings.items()):
        logger.info(
            "  Job %d : %6.1f s  (%4.1f min)", job_num, elapsed, elapsed / 60
        )
    logger.info(
        "  TOTAL : %6.1f s  (%4.1f min)",
        pipeline_elapsed,
        pipeline_elapsed / 60,
    )
    logger.info("")
    logger.info("Final output: %s", job6_out)
    logger.info("Log directory: %s", _LOGS_DIR)
    logger.info("Pipeline log: %s", _LOG_FILE)
    logger.info("═" * 70)

    # Write a concise timing summary file alongside the main log
    summary_path = _LOGS_DIR / f"summary_{_RUN_TS}.txt"
    with open(summary_path, "w", encoding="utf-8") as sf:
        sf.write(f"Pipeline Run Summary – {_RUN_TS}\n")
        sf.write("=" * 50 + "\n")
        sf.write(f"Input:  {args.input}\n")
        sf.write(f"Top-N:  {args.top_n}\n")
        sf.write(f"Reducers: {args.num_reducers}\n\n")
        for job_num, elapsed in sorted(timings.items()):
            sf.write(f"  Job {job_num}: {elapsed:7.1f}s  ({elapsed / 60:.1f} min)\n")
        sf.write(f"  TOTAL : {pipeline_elapsed:7.1f}s  ({pipeline_elapsed / 60:.1f} min)\n")
    logger.info("Summary written to: %s", summary_path)


if __name__ == "__main__":
    main()
