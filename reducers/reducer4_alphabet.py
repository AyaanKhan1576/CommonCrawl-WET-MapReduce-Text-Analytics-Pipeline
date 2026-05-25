#!/usr/bin/env python3
"""
reducer4_alphabet.py  –  Job 4 Reducer: Alphabet Distribution
==============================================================
Input  : Sorted  <letter>TAB<weighted_count>  from all Mapper 4 instances.
Output : <letter>TAB<total_weighted_count>TAB<percentage>

Aggregates per-letter weighted counts into a complete alphabet distribution
table.  After summing all letter counts the reducer computes each letter's
percentage share of the total, giving an easy-to-read distribution profile.

Output columns (tab-separated)
-------------------------------
  letter      : single lowercase English letter  (a–z)
  total_count : total weighted corpus usage of this letter
  pct         : percentage of all letter usage this letter represents  (2 dp)

PEP 8 compliance: line length ≤ 99.
"""

import sys
import logging
from collections import defaultdict

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    stream=sys.stderr,
    level=logging.INFO,
    format="[Reducer4] %(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


def main() -> None:
    """
    Entry point for the Job 4 Reducer.

    Reads sorted (letter, weighted_count) pairs, aggregates by letter, then
    computes percentage distribution and emits:

        <letter>\\t<total_count>\\t<percentage>
    """
    # Accumulate all counts before emitting (needed for percentage calc)
    totals: dict = defaultdict(int)

    logger.info("Reducer4 starting – accumulating letter counts")

    for raw_line in sys.stdin:
        raw_line = raw_line.rstrip("\n")

        if "\t" not in raw_line:
            continue

        letter, count_str = raw_line.split("\t", 1)

        try:
            count = int(count_str)
        except ValueError:
            continue

        if len(letter) == 1 and letter.isalpha():
            totals[letter.lower()] += count

    grand_total = sum(totals.values())
    logger.info(
        "Reducer4 aggregation complete: distinct_letters=%d  grand_total=%d",
        len(totals),
        grand_total,
    )

    # Emit sorted by letter (a–z)
    for letter in sorted(totals.keys()):
        total_count = totals[letter]
        pct = round(100.0 * total_count / grand_total, 2) if grand_total else 0.0
        print(f"{letter}\t{total_count}\t{pct}")

    logger.info("Reducer4 done: letters_emitted=%d", len(totals))


if __name__ == "__main__":
    main()
