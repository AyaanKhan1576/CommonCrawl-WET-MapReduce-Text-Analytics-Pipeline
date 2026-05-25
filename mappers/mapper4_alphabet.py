#!/usr/bin/env python3
"""
mapper4_alphabet.py  –  Job 4 Mapper: Alphabet Distribution Analysis
=====================================================================
Input  : <word>TAB<count>  (Job 2 output – corpus word frequencies)
Output : <letter>TABint  – weighted letter frequency across the entire corpus.

For each word-count pair the mapper emits one line per *unique* character in
that word, weighted by the word's corpus frequency:

    emit(char, count)  for each unique char c in word

This computes the *expected character yield* — i.e., how many times each
letter of the alphabet would appear if you printed every word in the corpus
exactly  <count>  times.

Why unique characters per word rather than all occurrences?
-----------------------------------------------------------
Counting unique characters per word avoids over-weighting for words that
repeat the same letter many times (e.g., "aardvark" has two 'a's, but for
distribution analysis we want to know which words *use* each letter, so we
multiply by the word frequency rather than repeating character counts).

If you prefer total character occurrences, replace `set(word)` with `word`.
Both variants are analytically defensible; the chosen approach focuses on
*vocabulary coverage* rather than raw character occurrence count.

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
    format="[Mapper4] %(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

_LOG_INTERVAL = 100_000


def main() -> None:
    """
    Entry point for the Job 4 Mapper.

    Emits per-character weighted counts:

        <letter>\\t<weighted_count>
    """
    words_processed = 0

    logger.info("Mapper4 starting")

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

        # Emit one entry per *unique* letter in the word, weighted by count
        for char in set(word):
            if char.isalpha():   # Safety guard (words should be clean already)
                print(f"{char}\t{count}")

        if words_processed % _LOG_INTERVAL == 0:
            logger.info("Progress: words_processed=%d", words_processed)

    logger.info("Mapper4 done: words_processed=%d", words_processed)


if __name__ == "__main__":
    main()
