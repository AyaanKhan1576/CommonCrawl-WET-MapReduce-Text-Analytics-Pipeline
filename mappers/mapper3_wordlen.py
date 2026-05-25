#!/usr/bin/env python3
"""
mapper3_wordlen.py  –  Job 3 Mapper: Word Length Bucketing
===========================================================
Input  : <word>TAB<count>  (Job 2 output – corpus word frequencies)
Output : <length>TAB<count>TAB1
         where  length = len(word)
                count  = corpus frequency of that word
                1      = signals one distinct word in this bucket

The reducer (reducer3_wordlen.py) will:
  - Sum all count values  → total_occurrences for words of this length
  - Sum all 1-values      → number of distinct words of this length

This two-field emission pattern gives the reducer everything it needs to
compute a richer statistical summary per word-length bucket.

Example
-------
  Input line:  "hadoop\\t4500"
  len("hadoop") = 6
  Emits:        "6\\t4500\\t1"

PEP 8 compliance: line length ≤ 99.
"""

import sys
import logging

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    stream=sys.stderr,
    level=logging.INFO,
    format="[Mapper3] %(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

_LOG_INTERVAL = 100_000  # Log every N words processed


def main() -> None:
    """
    Entry point for the Job 3 Mapper.

    Emits per-length bucket entries:

        <word_length>\\t<word_count>\\t1
    """
    words_processed = 0

    logger.info("Mapper3 starting")

    for raw_line in sys.stdin:
        raw_line = raw_line.rstrip("\n")

        if "\t" not in raw_line:
            continue

        word, count_str = raw_line.split("\t", 1)

        try:
            count = int(count_str)
        except ValueError:
            continue

        length = len(word)
        # Emit:  length  TAB  word_count  TAB  1 (distinct-word marker)
        print(f"{length}\t{count}\t1")
        words_processed += 1

        if words_processed % _LOG_INTERVAL == 0:
            logger.info("Progress: words_processed=%d", words_processed)

    logger.info("Mapper3 done: words_processed=%d", words_processed)


if __name__ == "__main__":
    main()
