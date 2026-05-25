#!/usr/bin/env python3
"""
reducer5_topn.py  –  Job 5 Reducer: Global Top-N Word Selection
================================================================
Input  : TOPN_CANDIDATE\\t<count>\\t<word>  (from all Mapper 5 instances)
Output : <word>\\t<count>  – global top-N most frequent words, sorted by count
         descending (highest frequency first).

All mapper candidates arrive at this single reducer (constant TOPN_CANDIDATE
key).  The reducer collects all candidates into a list, sorts by count
descending, and emits the top-N entries with their final corpus counts.

This output feeds Job 6 (mapper6_filter / reducer6_filter), which applies
stopword filtering and produces the final analytical ranking.

Configuration
-------------
  TOP_N – override at runtime: export TOP_N=500
          Defaults to 1000 to match mapper5.

PEP 8 compliance: line length ≤ 99.
"""

import sys
import os
import logging

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    stream=sys.stderr,
    level=logging.INFO,
    format="[Reducer5] %(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

TOP_N = int(os.getenv("TOP_N", "1000"))


def main() -> None:
    """
    Entry point for the Job 5 Reducer.

    Collects all TOPN_CANDIDATE records, sorts by count descending, emits
    the global top-N:

        <word>\\t<count>
    """
    candidates: list = []  # List of (count, word)
    records_received = 0

    logger.info("Reducer5 starting – collecting all TOPN candidates")

    for raw_line in sys.stdin:
        raw_line = raw_line.rstrip("\n")

        parts = raw_line.split("\t")
        if len(parts) != 3:
            continue

        _key, count_str, word = parts

        try:
            count = int(count_str)
        except ValueError:
            continue

        candidates.append((count, word))
        records_received += 1

    logger.info(
        "Reducer5 received %d candidates from all mappers – sorting",
        records_received,
    )

    # Sort descending by count; break ties alphabetically
    candidates.sort(key=lambda x: (-x[0], x[1]))

    top_candidates = candidates[:TOP_N]

    for count, word in top_candidates:
        print(f"{word}\t{count}")

    logger.info(
        "Reducer5 done: emitted top-%d words  (max_count=%s  min_count=%s)",
        len(top_candidates),
        top_candidates[0][0] if top_candidates else "N/A",
        top_candidates[-1][0] if top_candidates else "N/A",
    )


if __name__ == "__main__":
    main()
