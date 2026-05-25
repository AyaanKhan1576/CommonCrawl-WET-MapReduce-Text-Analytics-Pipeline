#!/usr/bin/env python3
"""
reducer3_wordlen.py  –  Job 3 Reducer: Word Length Statistics
=============================================================
Input  : Sorted  <length>TAB<count>TAB<distinct_flag>  from all Mapper 3 instances.
Output : <length>TAB<total_occurrences>TAB<distinct_word_count>TAB<avg_freq>

Per bucket (word-length), the reducer computes:
  • total_occurrences  – how many times words of this length appear in corpus
  • distinct_word_count – how many unique words have this length  
  • avg_freq           – average corpus frequency per distinct word of this length
                        (total_occurrences / distinct_word_count), rounded to 2 dp

These statistics reveal the structural vocabulary profile of the corpus:
  - Very short words (2–4 chars) dominate by frequency (function words).
  - Medium words (5–10 chars) are the richest in distinct vocabulary.
  - Long words (>15 chars) are rare events.

Output is tab-separated to be parseable by downstream consumers (Job 5,
analysis scripts, and the report generator).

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
    format="[Reducer3] %(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


def main() -> None:
    """
    Entry point for the Job 3 Reducer.

    Groups consecutive lines by word-length bucket and computes aggregate
    statistics.  Emits:

        <length>\\t<total_occurrences>\\t<distinct_words>\\t<avg_freq>
    """
    current_length  = None
    total_occ       = 0
    total_distinct  = 0
    buckets_emitted = 0

    logger.info("Reducer3 starting")

    for raw_line in sys.stdin:
        raw_line = raw_line.rstrip("\n")

        parts = raw_line.split("\t")
        if len(parts) != 3:
            continue

        length_str, count_str, distinct_str = parts

        try:
            length   = int(length_str)
            count    = int(count_str)
            distinct = int(distinct_str)
        except ValueError:
            continue

        if length == current_length:
            total_occ      += count
            total_distinct += distinct
        else:
            if current_length is not None:
                avg_freq = round(total_occ / total_distinct, 2) if total_distinct else 0.0
                print(
                    f"{current_length}\t{total_occ}\t"
                    f"{total_distinct}\t{avg_freq}"
                )
                buckets_emitted += 1

            current_length = length
            total_occ      = count
            total_distinct = distinct

    # Flush last bucket
    if current_length is not None:
        avg_freq = round(total_occ / total_distinct, 2) if total_distinct else 0.0
        print(
            f"{current_length}\t{total_occ}\t"
            f"{total_distinct}\t{avg_freq}"
        )
        buckets_emitted += 1

    logger.info("Reducer3 done: length_buckets_emitted=%d", buckets_emitted)


if __name__ == "__main__":
    main()
