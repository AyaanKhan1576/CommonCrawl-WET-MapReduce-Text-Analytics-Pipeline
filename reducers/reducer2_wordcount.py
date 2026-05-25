#!/usr/bin/env python3
"""
reducer2_wordcount.py  –  Job 2 Reducer: Word Count Aggregation
================================================================
Input  : Sorted  <word>TAB1  pairs from all Mapper 2 instances.
Output : <word>TAB<total_count>  – corpus-wide frequency for each word.

This is the canonical Hadoop MapReduce word-count reducer.  Hadoop guarantees
that all records for a given key (word) arrive together and in sorted order,
so a simple counter reset on key change is sufficient.

Design choice: counts are emitted as plain integers for easy downstream
parsing by Jobs 3, 4, and 5.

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
    format="[Reducer2] %(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

_LOG_INTERVAL = 100_000  # Log every N unique words processed


def main() -> None:
    """
    Entry point for the Job 2 Reducer.

    Groups consecutive lines with the same word key and sums their counts.
    Emits:

        <word>\\t<total_count>
    """
    current_word  = None
    current_count = 0
    unique_words  = 0

    logger.info("Reducer2 starting")

    for raw_line in sys.stdin:
        raw_line = raw_line.rstrip("\n")

        if "\t" not in raw_line:
            continue

        word, count_str = raw_line.split("\t", 1)

        try:
            count = int(count_str)
        except ValueError:
            # Malformed count field – skip silently
            continue

        if word == current_word:
            current_count += count
        else:
            if current_word is not None:
                print(f"{current_word}\t{current_count}")
                unique_words += 1
                if unique_words % _LOG_INTERVAL == 0:
                    logger.info("Progress: unique_words=%d", unique_words)

            current_word  = word
            current_count = count

    # Flush the last word
    if current_word is not None:
        print(f"{current_word}\t{current_count}")
        unique_words += 1

    logger.info("Reducer2 done: unique_words_emitted=%d", unique_words)


if __name__ == "__main__":
    main()
