#!/usr/bin/env python3
"""
mapper6_filter.py  –  Job 6 Mapper: Filtered Content Word Extraction
====================================================================
Input  : <word>TAB<count>  (Job 5 output – top-N most frequent words)
Output : <count_sortkey>TAB<word>TAB<count>TAB<length>TAB<is_stopword>

Processing steps
----------------
1. Read each top-N word with its corpus count.
2. Classify each word as a stopword (1) or content word (0) using the
   shared utils/stopwords module.
3. Attach the word's character length.
4. Emit with a *reverse sort key* so that Hadoop's natural ascending sort
   delivers words to the reducer in DESCENDING frequency order without any
   custom comparator configuration.

Reverse sort key technique
--------------------------
Hadoop Streaming sorts keys lexicographically in ascending order.  To get
descending numeric sort, we zero-pad the count and subtract it from a large
constant (_SORT_MAX).  For example, count=4500 with _SORT_MAX=10^9 gives
sort key "0000995500".  This ensures the most-frequent words appear first
in the sorted stream reaching the reducer.

PEP 8 compliance: line length ≤ 99.
"""

import sys
import os
import logging

# ---------------------------------------------------------------------------
# Make utils importable both locally AND in Hadoop worker environments.
# ---------------------------------------------------------------------------
_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, ".."))   # local development
sys.path.insert(0, _HERE)                         # local development
sys.path.insert(0, ".")                            # Hadoop worker CWD

try:
    from utils.stopwords import is_stopword   # local run
except ImportError:
    from stopwords import is_stopword         # Hadoop worker (flat files)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    stream=sys.stderr,
    level=logging.INFO,
    format="[Mapper6] %(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
_SORT_MAX  = 10 ** 15   # Subtract count from this to get descending sort key
_KEY_WIDTH = 15         # Zero-pad to this width for lexicographic sort


def main() -> None:
    """
    Entry point for the Job 6 Mapper.

    Emits per-word enriched records sorted (via reverse key) by descending
    frequency:

        <reverse_count_key>\\t<word>\\t<count>\\t<length>\\t<is_stopword>
    """
    words_processed = 0

    logger.info("Mapper6 starting")

    for raw_line in sys.stdin:
        raw_line = raw_line.rstrip("\n")

        if "\t" not in raw_line:
            continue

        word, count_str = raw_line.split("\t", 1)

        try:
            count = int(count_str)
        except ValueError:
            continue

        stopword_flag = 1 if is_stopword(word) else 0
        length = len(word)

        # Reverse sort key: zero-padded (_SORT_MAX – count)
        sort_key = str(_SORT_MAX - count).zfill(_KEY_WIDTH)

        print(f"{sort_key}\t{word}\t{count}\t{length}\t{stopword_flag}")
        words_processed += 1

    logger.info("Mapper6 done: words_processed=%d", words_processed)


if __name__ == "__main__":
    main()
