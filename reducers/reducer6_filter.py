#!/usr/bin/env python3
"""
reducer6_filter.py  –  Job 6 Reducer: Final Filtered Analytical Ranking
========================================================================
Input  : Sorted  <sort_key>TAB<word>TAB<count>TAB<length>TAB<stopword_flag>
         (delivered in descending frequency order due to mapper6 reverse key)
Output : <rank>TAB<word>TAB<count>TAB<length>TAB<category>

This is the terminal stage of the pipeline.  It produces two interleaved
output sections — distinguished by the category field:

  CONTENT  – content-bearing words (not stopwords); assigned a global rank.
  STOPWORD – function words; recorded but ranked separately.

Output columns (tab-separated)
-------------------------------
  rank      : integer rank within category (1 = most frequent)
  word      : the word
  count     : corpus frequency
  length    : character length
  category  : "CONTENT" | "STOPWORD"

This final output is suitable for:
  - Direct human inspection of high-value vocabulary
  - Plotting frequency–rank (Zipf) curves
  - Generating the assignment report's sample output section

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
    format="[Reducer6] %(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


def main() -> None:
    """
    Entry point for the Job 6 Reducer.

    Assigns ranks, classifies words, and emits the final annotated ranking:

        <rank>\\t<word>\\t<count>\\t<length>\\t<category>
    """
    content_rank  = 0
    stop_rank     = 0
    total_emitted = 0

    logger.info("Reducer6 starting – assigning final ranks")

    for raw_line in sys.stdin:
        raw_line = raw_line.rstrip("\n")

        parts = raw_line.split("\t")
        if len(parts) != 5:
            continue

        _sort_key, word, count_str, length_str, stopword_str = parts

        try:
            count       = int(count_str)
            length      = int(length_str)
            is_stopword = int(stopword_str)
        except ValueError:
            continue

        if is_stopword:
            stop_rank += 1
            category   = "STOPWORD"
            rank       = stop_rank
        else:
            content_rank += 1
            category      = "CONTENT"
            rank          = content_rank

        print(f"{rank}\t{word}\t{count}\t{length}\t{category}")
        total_emitted += 1

    logger.info(
        "Reducer6 done: total_emitted=%d  content_words=%d  stopwords=%d",
        total_emitted,
        content_rank,
        stop_rank,
    )


if __name__ == "__main__":
    main()
