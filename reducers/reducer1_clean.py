#!/usr/bin/env python3
"""
reducer1_clean.py  –  Job 1 Reducer: Document Text Consolidation
=================================================================
Input  : Sorted key-value pairs  <doc_id>TAB<word_sequence>
         (Multiple mappers may emit the same doc_id for large documents that
         span more than one Hadoop input split.)
Output : <doc_id>TAB<merged_word_sequence>  – one line per unique document.

Why this reducer is needed
--------------------------
WARC records can exceed the default Hadoop block size (128 MB).  When a file
is split across two blocks, both block mappers will independently parse
partial records sharing the same URL hash (doc_id).  The reducer merges all
partial word sequences for the same doc_id into one consolidated line, so
that Job 2 (Word Count) sees complete document representations.

For most documents (< 1 block), this reducer acts as a pass-through.

PEP 8 compliance: line length ≤ 99, spaces around operators, docstrings.
"""

import sys
import logging

# ---------------------------------------------------------------------------
# Logging to stderr only
# ---------------------------------------------------------------------------
logging.basicConfig(
    stream=sys.stderr,
    level=logging.INFO,
    format="[Reducer1] %(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration constants
# ---------------------------------------------------------------------------
_LOG_INTERVAL = 50_000   # Log progress every N documents emitted


def main() -> None:
    """
    Entry point for the Job 1 Reducer.

    Groups consecutive lines sharing the same doc_id (Hadoop guarantees
    sorted input to reducers) and concatenates their word sequences.
    Emits one line per unique doc_id:

        <doc_id>\\t<full_word_sequence>
    """
    current_doc_id  = None
    word_parts: list = []
    docs_emitted    = 0

    logger.info("Reducer1 starting")

    for raw_line in sys.stdin:
        raw_line = raw_line.rstrip("\n")

        # Guard against malformed lines (no tab separator)
        if "\t" not in raw_line:
            continue

        doc_id, words = raw_line.split("\t", 1)

        if doc_id == current_doc_id:
            # Same document – accumulate word fragments
            word_parts.append(words)
        else:
            # New document – flush previous if any
            if current_doc_id is not None:
                merged = " ".join(word_parts)
                print(f"{current_doc_id}\t{merged}")
                docs_emitted += 1
                if docs_emitted % _LOG_INTERVAL == 0:
                    logger.info("Progress: docs_emitted=%d", docs_emitted)

            current_doc_id = doc_id
            word_parts = [words]

    # Flush the last document group
    if current_doc_id is not None:
        merged = " ".join(word_parts)
        print(f"{current_doc_id}\t{merged}")
        docs_emitted += 1

    logger.info("Reducer1 done: docs_emitted=%d", docs_emitted)


if __name__ == "__main__":
    main()
