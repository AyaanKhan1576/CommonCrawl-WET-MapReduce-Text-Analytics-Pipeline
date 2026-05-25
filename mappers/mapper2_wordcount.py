#!/usr/bin/env python3
"""
mapper2_wordcount.py  –  Job 2 Mapper: Word Tokenisation
=========================================================
Input  : <doc_id>TAB<cleaned_word_sequence>  (Job 1 output)
Output : <word>TAB1  – one line per word token encountered in all documents.

The mapper tokenises the pre-cleaned word sequence from each document and
emits the classic word-count pattern used by the subsequent reducer.

Because Job 1 has already:
  - lower-cased all text
  - stripped non-alphabetic characters
  - removed very short / very long tokens

… this mapper performs *no additional cleaning* – it simply splits on
whitespace and emits.  This separation of concerns keeps each job focused
and makes the pipeline easy to debug stage-by-stage.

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
    format="[Mapper2] %(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

_LOG_INTERVAL = 100_000  # Log every N documents processed


def main() -> None:
    """
    Entry point for the Job 2 Mapper.

    Reads cleaned document lines, splits into tokens, and emits:

        <word>\\t1

    for every token found.
    """
    docs_processed = 0
    words_emitted  = 0

    logger.info("Mapper2 starting")

    for raw_line in sys.stdin:
        raw_line = raw_line.rstrip("\n")

        if "\t" not in raw_line:
            continue  # Skip malformed lines

        # Split on the first tab only – value may contain spaces but not tabs
        _doc_id, word_sequence = raw_line.split("\t", 1)
        docs_processed += 1

        for word in word_sequence.split():
            print(f"{word}\t1")
            words_emitted += 1

        if docs_processed % _LOG_INTERVAL == 0:
            logger.info(
                "Progress: docs_processed=%d  words_emitted=%d",
                docs_processed,
                words_emitted,
            )

    logger.info(
        "Mapper2 done: docs_processed=%d  words_emitted=%d",
        docs_processed,
        words_emitted,
    )


if __name__ == "__main__":
    main()
