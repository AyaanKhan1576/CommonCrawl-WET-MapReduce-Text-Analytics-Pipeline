#!/usr/bin/env python3
"""
test_local.py  –  Local Pipeline Testing (Without Hadoop)
=========================================================
Tests each mapper and reducer pair against a small sample of the actual
WET data by piping data through the scripts locally – exactly as Hadoop
Streaming would, but on a single machine.

This enables rapid iteration and debugging before submitting to the cluster.

Test modes
----------
  --job 1-6      Test a specific job only.
  --all          Test all 6 jobs in sequence (default).
  --sample-files N   Number of WET files to use as test input (default: 2).

Usage
-----
    python test_local.py --all --sample-files 2
    python test_local.py --job 1
    python test_local.py --job 2 --job-1-output /tmp/j1_out.tsv

PEP 8 compliance: line length ≤ 99.
"""

import argparse
import logging
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
_SCRIPT_DIR   = Path(__file__).resolve().parent
_ROOT_DIR     = _SCRIPT_DIR.parent
_MAPPERS_DIR  = _ROOT_DIR / "mappers"
_REDUCERS_DIR = _ROOT_DIR / "reducers"
_UTILS_DIR    = _ROOT_DIR / "utils"
_DATA_DIR     = _ROOT_DIR.parent / "Data"
_LOGS_DIR     = _SCRIPT_DIR / "logs"
_LOGS_DIR.mkdir(exist_ok=True)
_RUN_TS  = datetime.now().strftime("%Y%m%d_%H%M%S")
_LOG_FILE = _LOGS_DIR / f"test_local_{_RUN_TS}.log"

# Add the repo root to Python path so imports work during local test
sys.path.insert(0, str(_ROOT_DIR))

# ---------------------------------------------------------------------------
# Logging – stdout + persistent file
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  [TEST]  %(levelname)s  %(message)s",
    datefmt="%H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(str(_LOG_FILE), mode="w", encoding="utf-8"),
    ],
)
logger = logging.getLogger("test_local")
logger.info("Test log file: %s", _LOG_FILE)


def run_mr_local(
    mapper_script: Path,
    reducer_script: Path,
    stdin_data: bytes,
    extra_env: dict = None,
) -> bytes:
    """
    Simulate a single MapReduce job locally.

    Pipes data through:  stdin → mapper → Unix sort → reducer → stdout

    Parameters
    ----------
    mapper_script  : Path   – path to mapper Python script
    reducer_script : Path   – path to reducer Python script
    stdin_data     : bytes  – raw bytes fed to the mapper's stdin
    extra_env      : dict   – extra environment variables (e.g., TOP_N)

    Returns
    -------
    bytes  – reducer stdout (the job's key-value output)
    """
    env = os.environ.copy()
    # Ensure utils/ is importable in subprocess
    env["PYTHONPATH"] = str(_SCRIPT_DIR) + ":" + env.get("PYTHONPATH", "")
    if extra_env:
        env.update(extra_env)

    # --- Mapper ---
    mapper_proc = subprocess.run(
        ["python3", str(mapper_script)],
        input=stdin_data,
        capture_output=True,
        env=env,
    )
    if mapper_proc.returncode != 0:
        logger.error("Mapper stderr:\n%s", mapper_proc.stderr.decode(errors="replace"))
        raise RuntimeError(f"Mapper failed: {mapper_script.name}")

    # Log mapper stderr (informational)
    if mapper_proc.stderr:
        for line in mapper_proc.stderr.decode(errors="replace").splitlines():
            logger.debug("  [mapper stderr] %s", line)

    # --- Sort (simulates Hadoop shuffle) ---
    sort_proc = subprocess.run(
        ["sort"],
        input=mapper_proc.stdout,
        capture_output=True,
    )

    # --- Reducer ---
    reducer_proc = subprocess.run(
        ["python3", str(reducer_script)],
        input=sort_proc.stdout,
        capture_output=True,
        env=env,
    )
    if reducer_proc.returncode != 0:
        logger.error("Reducer stderr:\n%s", reducer_proc.stderr.decode(errors="replace"))
        raise RuntimeError(f"Reducer failed: {reducer_script.name}")

    if reducer_proc.stderr:
        for line in reducer_proc.stderr.decode(errors="replace").splitlines():
            logger.debug("  [reducer stderr] %s", line)

    return reducer_proc.stdout


def load_sample_wet_data(n_files: int) -> bytes:
    """
    Read the first *n_files* files from the local Data directory and
    return their raw bytes concatenated.
    """
    files = sorted(_DATA_DIR.iterdir())[:n_files]
    if not files:
        raise FileNotFoundError(f"No data files found in {_DATA_DIR}")

    logger.info("Loading %d sample WET file(s): %s …", len(files), [f.name for f in files])
    chunks = []
    for f in files:
        with open(f, "rb") as fh:
            chunks.append(fh.read())
    total = sum(len(c) for c in chunks)
    logger.info("Total sample data: %.1f MB", total / 1024 / 1024)
    return b"".join(chunks)


def print_sample(data: bytes, label: str, n: int = 15) -> None:
    """Print the first *n* lines of *data* (bytes) with a label."""
    lines = data.decode(errors="replace").splitlines()[:n]
    logger.info("─── %s (first %d lines) ───", label, n)
    for i, line in enumerate(lines, 1):
        # Truncate very long lines for readability
        display = line[:120] + "…" if len(line) > 120 else line
        logger.info("  %3d: %s", i, display)
    logger.info("  … (%d total lines)", len(data.decode(errors="replace").splitlines()))


def test_all_jobs(n_sample_files: int) -> None:
    """
    Run all 6 jobs locally in sequence, using each job's output as the
    next job's input.
    """
    logger.info("=" * 65)
    logger.info("LOCAL PIPELINE TEST  –  %d sample WET file(s)", n_sample_files)
    logger.info("=" * 65)

    # -----------------------------------------------------------------------
    # Job 1: Text Extraction & Cleaning
    # -----------------------------------------------------------------------
    logger.info("\n>>> JOB 1: Text Extraction and Cleaning")
    raw_wet = load_sample_wet_data(n_sample_files)
    j1_output = run_mr_local(
        _MAPPERS_DIR  / "mapper1_clean.py",
        _REDUCERS_DIR / "reducer1_clean.py",
        raw_wet,
    )
    print_sample(j1_output, "Job 1 output (doc_id → cleaned text)")

    # -----------------------------------------------------------------------
    # Job 2: Word Count
    # -----------------------------------------------------------------------
    logger.info("\n>>> JOB 2: Word Count Aggregation")
    j2_output = run_mr_local(
        _MAPPERS_DIR  / "mapper2_wordcount.py",
        _REDUCERS_DIR / "reducer2_wordcount.py",
        j1_output,
    )
    print_sample(j2_output, "Job 2 output (word → count)")

    # -----------------------------------------------------------------------
    # Job 3: Word Length Statistics
    # -----------------------------------------------------------------------
    logger.info("\n>>> JOB 3: Word Length Statistics")
    j3_output = run_mr_local(
        _MAPPERS_DIR  / "mapper3_wordlen.py",
        _REDUCERS_DIR / "reducer3_wordlen.py",
        j2_output,
    )
    print_sample(j3_output, "Job 3 output (length → total, distinct, avg_freq)")

    # -----------------------------------------------------------------------
    # Job 4: Alphabet Distribution  (uses Job 2 output – fan-out branch)
    # -----------------------------------------------------------------------
    logger.info("\n>>> JOB 4: Alphabet Distribution Analysis (fan-out from Job 2)")
    j4_output = run_mr_local(
        _MAPPERS_DIR  / "mapper4_alphabet.py",
        _REDUCERS_DIR / "reducer4_alphabet.py",
        j2_output,   # <─── Job 2 output (same as Job 3 input)
    )
    print_sample(j4_output, "Job 4 output (letter → count, percent)")

    # -----------------------------------------------------------------------
    # Job 5: Top-N Words  (uses Job 2 output – fan-out branch)
    # -----------------------------------------------------------------------
    top_n = 50  # Smaller N for local test
    logger.info("\n>>> JOB 5: Top-%d Frequent Words (fan-out from Job 2)", top_n)
    j5_output = run_mr_local(
        _MAPPERS_DIR  / "mapper5_topn.py",
        _REDUCERS_DIR / "reducer5_topn.py",
        j2_output,
        extra_env={"TOP_N": str(top_n)},
    )
    print_sample(j5_output, f"Job 5 output (top-{top_n} words)")

    # -----------------------------------------------------------------------
    # Job 6: Final Filtered Ranking
    # -----------------------------------------------------------------------
    logger.info("\n>>> JOB 6: Final Filtered Ranking")
    j6_output = run_mr_local(
        _MAPPERS_DIR  / "mapper6_filter.py",
        _REDUCERS_DIR / "reducer6_filter.py",
        j5_output,
    )
    print_sample(j6_output, "Job 6 output (rank → word, count, length, category)", n=40)

    # -----------------------------------------------------------------------
    # Save all job outputs to the logs directory for later inspection
    # -----------------------------------------------------------------------
    test_out_dir = _LOGS_DIR / f"test_outputs_{_RUN_TS}"
    test_out_dir.mkdir(parents=True, exist_ok=True)

    output_map = {
        "job1_cleaned_docs.tsv":       j1_output,
        "job2_word_counts.tsv":        j2_output,
        "job3_word_length_stats.tsv":  j3_output,
        "job4_alphabet_dist.tsv":      j4_output,
        "job5_top_words.tsv":          j5_output,
        "job6_final_ranking.tsv":      j6_output,
    }
    for fname, data in output_map.items():
        fpath = test_out_dir / fname
        fpath.write_bytes(data)
        logger.info("Saved %s  (%d lines, %d bytes)",
                    fpath, len(data.splitlines()), len(data))

    line_counts = {k: len(v.splitlines()) for k, v in [
        ("J1", j1_output), ("J2", j2_output), ("J3", j3_output),
        ("J4", j4_output), ("J5", j5_output), ("J6", j6_output),
    ]}

    logger.info("\n" + "=" * 65)
    logger.info("ALL 6 JOBS PASSED LOCAL TEST")
    logger.info(
        "Output line counts: J1=%d  J2=%d  J3=%d  J4=%d  J5=%d  J6=%d",
        line_counts["J1"], line_counts["J2"], line_counts["J3"],
        line_counts["J4"], line_counts["J5"], line_counts["J6"],
    )
    logger.info("Local test outputs saved to: %s", test_out_dir)
    logger.info("Full test log saved to:      %s", _LOG_FILE)
    logger.info("=" * 65)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Run local (no-Hadoop) tests of the pipeline jobs.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument(
        "--sample-files", type=int, default=2,
        help="Number of WET files to include in the test sample.",
    )
    p.add_argument(
        "--all", action="store_true", default=True,
        help="Run all 6 jobs in sequence (default).",
    )
    p.add_argument(
        "-v", "--verbose", action="store_true",
        help="Enable DEBUG level logging.",
    )
    return p


def main() -> None:
    args = build_arg_parser().parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    test_all_jobs(n_sample_files=args.sample_files)


if __name__ == "__main__":
    main()
