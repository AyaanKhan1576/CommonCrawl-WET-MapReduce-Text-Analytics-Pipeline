#!/usr/bin/env python3
"""
mapper1_clean.py  –  Job 1 Mapper: WET Text Extraction & Cleaning
==================================================================
Input  : Lines from raw WARC/WET files (via Hadoop Streaming stdin).
Output : <url>TAB<cleaned_text>  – one line per parsed conversion record.

Processing steps
----------------
1. State-machine WARC parser (from utils.warc_parser) identifies conversion
   records and extracts their plain-text body.
2. Text is Unicode-normalised, lower-cased, and stripped of non-alpha chars.
3. The URL is hashed to a compact numeric ID to keep key sizes small.
4. Emit:  <url_hash>TAB<cleaned_word_sequence>

NOTE: Because Hadoop Streaming splits files at byte boundaries, the parser
silently skips partial records at the start of every split – this results in
at most one missed record per block boundary, which is acceptable for a
large-scale corpus analysis.

PEP 8 compliance: line length ≤ 99, spaces around operators, docstrings.
"""

import sys
import os
import hashlib
import logging

# ---------------------------------------------------------------------------
# Make utils importable both locally AND in Hadoop worker environments.
# When Hadoop Streaming distributes files via -files, they land as flat
# files in the task working directory (no utils/ sub-directory).  We try
# both import styles so the script works in both contexts.
# ---------------------------------------------------------------------------
_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, ".."))   # local development
sys.path.insert(0, _HERE)                         # local development
sys.path.insert(0, ".")                            # Hadoop worker CWD

try:
    from utils.warc_parser import WARCStreamParser  # local run
except ImportError:
    from warc_parser import WARCStreamParser        # Hadoop worker (flat files)

# ---------------------------------------------------------------------------
# Logging – goes to stderr so it does NOT pollute the key-value tab output
# ---------------------------------------------------------------------------
logging.basicConfig(
    stream=sys.stderr,
    level=logging.INFO,
    format="[Mapper1] %(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration constants
# ---------------------------------------------------------------------------
_MIN_WORD_LENGTH  = 2    # Skip single-char tokens (noise)
_MAX_WORD_LENGTH  = 40   # Skip implausibly long "words" (URLs embedded in text)
_MIN_DOC_WORDS    = 5    # Skip documents with fewer than this many clean words
_LOG_INTERVAL     = 1_000  # Log progress every N records


def url_to_id(url: str) -> str:
    """
    Convert a URL to a short hex hash used as the document key.

    Using a hash prevents very long URLs from bloating the shuffle phase
    while still providing a unique and deterministic document identifier.

    Parameters
    ----------
    url : str  – the WARC-Target-URI string

    Returns
    -------
    str  – 12-character hex digest (48 bits of SHA-256)
    """
    return hashlib.sha256(url.encode("utf-8", errors="replace")).hexdigest()[:12]


def filter_words(raw_text: str) -> str:
    """
    Accept the cleaned text string produced by WARCStreamParser and filter
    individual tokens by length constraints.

    Parameters
    ----------
    raw_text : str  – space-separated cleaned words from the parser

    Returns
    -------
    str  – space-separated filtered word sequence (may be empty)
    """
    tokens = [
        w for w in raw_text.split()
        if _MIN_WORD_LENGTH <= len(w) <= _MAX_WORD_LENGTH
    ]
    return " ".join(tokens)


def main() -> None:
    """
    Entry point for the Job 1 Mapper.

    Reads WARC/WET lines from stdin via the WARCStreamParser, filters and
    emits each document as a single tab-separated key-value line:

        <doc_id>\\t<word1> <word2> … <wordN>
    """
    parser              = WARCStreamParser()
    records_processed   = 0
    records_emitted     = 0
    records_skipped     = 0

    logger.info("Mapper1 starting – reading from stdin")

    for url, cleaned_text in parser.parse_stream(sys.stdin):
        records_processed += 1

        filtered = filter_words(cleaned_text)
        word_count = len(filtered.split()) if filtered else 0

        if word_count < _MIN_DOC_WORDS:
            records_skipped += 1
            continue

        doc_id = url_to_id(url)
        # Emit key=doc_id, value=filtered cleaned text
        print(f"{doc_id}\t{filtered}")
        records_emitted += 1

        if records_processed % _LOG_INTERVAL == 0:
            logger.info(
                "Progress: processed=%d  emitted=%d  skipped=%d",
                records_processed,
                records_emitted,
                records_skipped,
            )

    logger.info(
        "Mapper1 done: processed=%d  emitted=%d  skipped=%d",
        records_processed,
        records_emitted,
        records_skipped,
    )


if __name__ == "__main__":
    main()
