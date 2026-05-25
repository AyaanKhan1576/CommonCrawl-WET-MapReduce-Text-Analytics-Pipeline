#!/usr/bin/env python3
"""
hdfs_setup.py  –  Hadoop / HDFS Initialisation and Data Upload
===============================================================
One-click helper that:
  1. Checks that Hadoop daemons (NameNode, DataNode, YARN) are already
     running; offers to start them if not.
  2. Creates the required HDFS directory tree.
  3. Uploads the local WET data files to HDFS with a progress bar.
  4. Verifies counts and sizes after upload.

Run this script ONCE before executing driver.py.

Usage
-----
    python hdfs_setup.py [--local-data-dir PATH] [--hdfs-input-dir PATH]
                         [--dry-run] [--skip-upload]

Arguments
---------
  --local-data-dir   Local directory containing the WET data files.
                     Default: ../Data   (relative to this script)
  --hdfs-input-dir   HDFS path where files will be uploaded.
                     Default: /pipeline/input
  --dry-run          Print commands without executing.
  --skip-upload      Skip the upload step (use if data already on HDFS).
  --start-hadoop     Attempt to start Hadoop daemons automatically if not running.

PEP 8 compliance: line length ≤ 99.
"""

import argparse
import logging
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
_SCRIPT_DIR   = Path(__file__).resolve().parent
_DEFAULT_DATA = _SCRIPT_DIR.parent / "Data"
_HADOOP_HOME  = Path(os.environ.get("HADOOP_HOME", "/usr/local/hadoop-3.4.2"))
_START_DFS    = _HADOOP_HOME / "sbin" / "start-dfs.sh"
_START_YARN   = _HADOOP_HOME / "sbin" / "start-yarn.sh"
_LOGS_DIR     = _SCRIPT_DIR / "logs"
_LOGS_DIR.mkdir(exist_ok=True)
_RUN_TS       = datetime.now().strftime("%Y%m%d_%H%M%S")
_LOG_FILE     = _LOGS_DIR / f"hdfs_setup_{_RUN_TS}.log"

# ---------------------------------------------------------------------------
# Logging – stdout + persistent file
# ---------------------------------------------------------------------------
_log_fmt     = "%(asctime)s  [SETUP]  %(levelname)s  %(message)s"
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
logger = logging.getLogger("hdfs_setup")
logger.info("Log file: %s", _LOG_FILE)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def run(cmd: list, check: bool = True, capture: bool = False) -> subprocess.CompletedProcess:
    """Run a shell command, optionally capturing output."""
    if capture:
        return subprocess.run(
            cmd, capture_output=True, text=True, check=False
        )
    return subprocess.run(cmd, text=True, check=check)


def is_hdfs_running() -> bool:
    """Return True if HDFS NameNode is responsive."""
    result = run(["hdfs", "dfs", "-ls", "/"], capture=True)
    return result.returncode == 0


def are_daemons_running() -> bool:
    """Check whether the expected Hadoop JVM processes are alive via jps."""
    result = run(["jps"], capture=True)
    if result.returncode != 0:
        return False
    output = result.stdout
    return "NameNode" in output and "DataNode" in output


def start_hadoop(dry_run: bool = False) -> None:
    """Start HDFS and YARN daemons."""
    logger.info("Starting HDFS daemons (%s) …", _START_DFS)
    if not dry_run:
        run([str(_START_DFS)])
        time.sleep(5)   # Give NameNode time to exit safe mode

    logger.info("Starting YARN daemons (%s) …", _START_YARN)
    if not dry_run:
        run([str(_START_YARN)])
        time.sleep(3)


def hdfs_mkdir(path: str, dry_run: bool = False) -> None:
    """Create an HDFS directory (including parents)."""
    cmd = ["hdfs", "dfs", "-mkdir", "-p", path]
    logger.info("hdfs mkdir -p %s", path)
    if not dry_run:
        run(cmd, check=False)


def hdfs_ls(path: str) -> list:
    """List files under an HDFS path.  Returns list of filenames."""
    result = run(["hdfs", "dfs", "-ls", path], capture=True)
    lines = []
    for line in result.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 8:
            lines.append(parts[-1])
    return lines


def hdfs_file_count(path: str) -> int:
    """Count files under an HDFS path."""
    return len(hdfs_ls(path))


def upload_files(
    local_dir: Path,
    hdfs_dir: str,
    dry_run: bool = False,
) -> None:
    """
    Upload all files from *local_dir* to *hdfs_dir* on HDFS.

    Shows a progress bar using only the standard library (no tqdm required).
    Files already present on HDFS (same name) are skipped to support
    interrupted-upload recovery.

    Parameters
    ----------
    local_dir : Path   – local directory containing WET data files
    hdfs_dir  : str    – destination HDFS directory
    dry_run   : bool   – if True, print commands but do not execute
    """
    files = sorted(local_dir.iterdir())
    if not files:
        logger.error("No files found in %s", local_dir)
        sys.exit(1)

    total = len(files)
    logger.info("Uploading %d files from %s → %s", total, local_dir, hdfs_dir)

    # Fetch existing HDFS files to allow resume
    existing: set = set()
    if not dry_run:
        existing = {Path(p).name for p in hdfs_ls(hdfs_dir)}
        if existing:
            logger.info(
                "  %d file(s) already present on HDFS – will skip them.",
                len(existing),
            )

    uploaded  = 0
    skipped   = 0
    failed    = 0
    bar_width = 40

    for idx, filepath in enumerate(files, start=1):
        filename = filepath.name

        # Progress bar (stdlib only)
        progress  = idx / total
        filled    = int(bar_width * progress)
        bar       = "█" * filled + "░" * (bar_width - filled)
        pct       = int(progress * 100)
        print(
            f"\r  [{bar}] {pct:3d}%  "
            f"{idx}/{total}  uploaded={uploaded}  skipped={skipped}",
            end="",
            flush=True,
        )

        if dry_run:
            logger.debug("[DRY-RUN] Would upload %s", filepath)
            uploaded += 1
            continue

        if filename in existing:
            skipped += 1
            continue

        # hdfs dfs -put <local_file> <hdfs_dest_dir>
        result = run(
            ["hdfs", "dfs", "-put", str(filepath), hdfs_dir],
            capture=True,
        )
        if result.returncode == 0:
            uploaded += 1
        else:
            failed += 1
            logger.warning(
                "\n  WARN: failed to upload %s: %s",
                filename,
                result.stderr.strip(),
            )

    print()  # newline after progress bar

    logger.info(
        "Upload complete: uploaded=%d  skipped=%d  failed=%d",
        uploaded, skipped, failed,
    )
    if failed > 0:
        logger.error("%d file(s) failed to upload.  Check HDFS capacity.", failed)
        sys.exit(1)


def verify_upload(local_dir: Path, hdfs_dir: str) -> None:
    """Compare local file count to HDFS file count and report disk usage."""
    local_count = sum(1 for _ in local_dir.iterdir())
    hdfs_count  = hdfs_file_count(hdfs_dir)

    if local_count == hdfs_count:
        logger.info(
            "Verification PASSED: %d files on HDFS match local directory.",
            hdfs_count,
        )
    else:
        logger.warning(
            "Verification WARN: local=%d  hdfs=%d  – counts differ!",
            local_count,
            hdfs_count,
        )

    # Report HDFS disk usage
    result = run(["hdfs", "dfs", "-du", "-s", "-h", hdfs_dir], capture=True)
    if result.returncode == 0 and result.stdout.strip():
        logger.info("HDFS usage: %s", result.stdout.strip())


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Initialise HDFS and upload WET data files.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--local-data-dir",  default=str(_DEFAULT_DATA))
    p.add_argument("--hdfs-input-dir",  default="/pipeline/input")
    p.add_argument("--dry-run",         action="store_true")
    p.add_argument("--skip-upload",     action="store_true")
    p.add_argument("--start-hadoop",    action="store_true",
                   help="Start HDFS/YARN daemons if not running.")
    return p


def main() -> None:
    args       = build_arg_parser().parse_args()
    local_dir  = Path(args.local_data_dir)
    hdfs_dir   = args.hdfs_input_dir

    # -----------------------------------------------------------------------
    # 1. Validate local data directory
    # -----------------------------------------------------------------------
    if not local_dir.is_dir():
        logger.error("Local data directory not found: %s", local_dir)
        sys.exit(1)

    file_count = sum(1 for _ in local_dir.iterdir())
    logger.info("Local data directory : %s  (%d files)", local_dir, file_count)

    # -----------------------------------------------------------------------
    # 2. Check / start Hadoop daemons
    # -----------------------------------------------------------------------
    if not args.dry_run:
        if not are_daemons_running():
            if args.start_hadoop:
                logger.info("Hadoop daemons not detected – starting …")
                start_hadoop(dry_run=False)
            else:
                logger.warning(
                    "Hadoop daemons do not appear to be running.\n"
                    "  → Run:  start-dfs.sh && start-yarn.sh\n"
                    "  → Or re-run this script with --start-hadoop"
                )
                # Proceed anyway – HDFS commands will fail and give clear errors

        if is_hdfs_running():
            logger.info("HDFS is reachable.")
        else:
            logger.error(
                "HDFS is NOT reachable.  Start Hadoop then re-run this script."
            )
            sys.exit(1)

    # -----------------------------------------------------------------------
    # 3. Create HDFS directory structure
    # -----------------------------------------------------------------------
    logger.info("Creating HDFS directory structure …")
    for path in [
        hdfs_dir,
        "/pipeline/job1_out",
        "/pipeline/job2_out",
        "/pipeline/job3_out",
        "/pipeline/job4_out",
        "/pipeline/job5_out",
        "/pipeline/job6_out",
    ]:
        hdfs_mkdir(path, dry_run=args.dry_run)

    # -----------------------------------------------------------------------
    # 4. Upload data
    # -----------------------------------------------------------------------
    if not args.skip_upload:
        upload_files(local_dir, hdfs_dir, dry_run=args.dry_run)
        if not args.dry_run:
            verify_upload(local_dir, hdfs_dir)
    else:
        logger.info("Skipping upload (--skip-upload specified).")

    logger.info("HDFS setup complete.  You may now run: python driver.py")


if __name__ == "__main__":
    main()
