#!/usr/bin/env python3
"""
mapper5_topn.py  –  Job 5 Mapper: Local Top-N Candidate Selection
===================================================================
Input  : <word>TAB<count>  (Job 2 output – corpus word frequencies)
Output : TOPN_CANDIDATE\\t<count>\\t<word>

Strategy: Two-phase Top-N
--------------------------
Finding the *global* top-N most frequent words in a distributed setting
requires a two-phase approach:

  Phase 1 (this mapper):
    Each mapper independently finds its *local* top-N words from the
    subset of data it processes.  A min-heap of capacity N is maintained
    in memory.  At mapper close, all N candidates are emitted with the
    constant key "TOPN_CANDIDATE" so that all records route to a single
    reducer instance.

  Phase 2 (reducer5_topn.py):
    The single reducer receives all mapper candidates (≤ num_mappers × N
    entries), sorts them, and emits the global top-N.

This approach is **memory-efficient** (each mapper holds at most N items)
and avoids a full shuffle of the entire word-count dataset.

Configuration
-------------
  TOP_N  – number of top words to select (default 1000)
           Override at runtime:  export TOP_N=500 before running.

PEP 8 compliance: line length ≤ 99.
"""

import sys
import os
import heapq
import logging

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    stream=sys.stderr,
    level=logging.INFO,
    format="[Mapper5] %(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOP_N         = int(os.getenv("TOP_N", "1000"))  # Number of top words
_LOG_INTERVAL = 100_000
_EMIT_KEY     = "TOPN_CANDIDATE"  # Constant key routes all output to one reducer


def main() -> None:
    """
    Entry point for the Job 5 Mapper.

    Maintains a min-heap of size TOP_N.  At cleanup, emits each candidate
    as:

        TOPN_CANDIDATE\\t<count>\\t<word>
    """
    # min-heap of (count, word) – min element is the lowest count in heap
    heap: list = []
    words_processed = 0

    logger.info("Mapper5 starting – TOP_N=%d", TOP_N)

    for raw_line in sys.stdin:
        raw_line = raw_line.rstrip("\n")

        if "\t" not in raw_line:
            continue

        word, count_str = raw_line.split("\t", 1)

        try:
            count = int(count_str)
        except ValueError:
            continue

        words_processed += 1

        if len(heap) < TOP_N:
            heapq.heappush(heap, (count, word))
        elif count > heap[0][0]:
            # New entry beats the current minimum → replace it
            heapq.heapreplace(heap, (count, word))

        if words_processed % _LOG_INTERVAL == 0:
            logger.info(
                "Progress: words_processed=%d  heap_size=%d  heap_min=%d",
                words_processed,
                len(heap),
                heap[0][0] if heap else 0,
            )

    logger.info(
        "Mapper5 input exhausted: words_processed=%d  candidates=%d",
        words_processed,
        len(heap),
    )

    # -----------------------------------------------------------------------
    # Emit all local top-N candidates to the single TOPN reducer
    # -----------------------------------------------------------------------
    for count, word in heap:
        print(f"{_EMIT_KEY}\t{count}\t{word}")

    logger.info("Mapper5 done: emitted %d candidates", len(heap))


if __name__ == "__main__":
    main()
