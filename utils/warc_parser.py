#!/usr/bin/env python3
"""
warc_parser.py
==============
Utility module for parsing WARC/WET (Web ARChive / Web Extracted Text) records.

WET files are produced by CommonCrawl and contain plain-text extractions of
web pages. Each file is a sequential series of WARC records, where:
  - The first record is a `warcinfo` header describing the batch.
  - All subsequent records are `conversion` type, each holding the extracted
    text of one URL.

WARC Record Structure
---------------------
    WARC/1.0                        ← magic start line
    WARC-Type: conversion           ← record type
    WARC-Target-URI: http://...     ← source URL
    Content-Length: NNN             ← byte count of the body
    ...other headers...
                                    ← blank line separates headers from body
    <plain text content>
                                    ← blank line ends the record (optional)

Hadoop Streaming splits input files at arbitrary byte offsets, which can bisect
a WARC record mid-way. The parser handles this gracefully by:
  - Skipping all output until the first complete `WARC/1.0` marker is seen.
  - Resetting state when a new `WARC/1.0` line is encountered.

Usage
-----
    from utils.warc_parser import WARCStreamParser

    parser = WARCStreamParser()
    for doc_url, doc_text in parser.parse_stream(sys.stdin):
        # doc_url  : str – the WARC-Target-URI of this document
        # doc_text : str – extracted, lightly-normalised text body
        process(doc_url, doc_text)
"""

import re
import sys
import unicodedata
from typing import Generator, Tuple

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_WARC_MAGIC   = "WARC/1.0"
_HDR_TYPE     = "warc-type"
_HDR_URI      = "warc-target-uri"
_TYPE_CONVERT = "conversion"
_TYPE_INFO    = "warcinfo"

# Minimum character threshold for a content line to be worth keeping
_MIN_LINE_CHARS = 3


# ---------------------------------------------------------------------------
# Text normalisation helpers
# ---------------------------------------------------------------------------

def normalize_line(text: str) -> str:
    """
    Normalise a single line of raw web text:
      1. NFKD Unicode normalisation (covers ligatures, full-width chars …)
      2. ASCII-only – non-ASCII bytes dropped.
      3. Lower-case.
      4. Replace everything that is not a-z or whitespace with a space.
      5. Collapse multiple spaces into one and strip edges.

    Returns the cleaned string, or '' if nothing survived cleaning.
    """
    # Step 1 – Unicode normalisation
    text = unicodedata.normalize("NFKD", text)
    # Step 2 – ASCII encoding (drops diacritics etc.)
    text = text.encode("ascii", "ignore").decode("ascii")
    # Step 3 – lower-case
    text = text.lower()
    # Step 4 – keep only alphabetic chars + spaces
    text = re.sub(r"[^a-z\s]", " ", text)
    # Step 5 – compress whitespace
    text = re.sub(r"\s+", " ", text).strip()
    return text


# ---------------------------------------------------------------------------
# Main parser class
# ---------------------------------------------------------------------------

class WARCStreamParser:
    """
    Stateful line-by-line WARC stream parser suitable for Hadoop Streaming.

    The parser is a simple finite-state machine with four states:

        INIT     – waiting for the first WARC/1.0 boundary (handles mid-split)
        HEADER   – consuming WARC header lines
        CONTENT  – consuming text body of a conversion record
        SKIP     – consuming body of a non-conversion record (warcinfo etc.)

    Call :meth:`parse_stream` to iterate over (url, cleaned_text) pairs.
    """

    # FSM states
    _S_INIT    = "INIT"
    _S_HEADER  = "HEADER"
    _S_CONTENT = "CONTENT"
    _S_SKIP    = "SKIP"

    def __init__(self):
        self._reset()

    def _reset(self):
        """Reset internal state for a new WARC record."""
        self._state       = self._S_INIT
        self._record_type = None
        self._record_url  = None
        self._content_buf = []

    def _flush(self) -> Tuple[str, str]:
        """
        Flush the content buffer and return (url, cleaned_text).
        Returns (None, None) if the buffer is empty.
        """
        if self._content_buf:
            text = " ".join(self._content_buf)
            url  = self._record_url or "unknown"
            self._content_buf = []
            return url, text
        return None, None

    def parse_stream(
        self,
        stream,
    ) -> Generator[Tuple[str, str], None, None]:
        """
        Iterate over a line-based stream (e.g., sys.stdin) and yield
        (url, cleaned_text) for every complete conversion record found.

        Parameters
        ----------
        stream : iterable of str
            Line-by-line input, typically sys.stdin in a Mapper context.

        Yields
        ------
        (url, cleaned_text) : Tuple[str, str]
            url          – WARC-Target-URI of the document.
            cleaned_text – Space-joined cleaned word tokens for the document.
        """
        for raw_line in stream:
            line = raw_line.rstrip("\n")

            # ------------------------------------------------------------------
            # A WARC/1.0 boundary always resets state.
            # Flush any buffered content from the previous record first.
            # ------------------------------------------------------------------
            if line.startswith(_WARC_MAGIC):
                if self._state == self._S_CONTENT:
                    url, text = self._flush()
                    if url and text:
                        yield url, text
                self._reset()
                self._state = self._S_HEADER
                continue

            # ------------------------------------------------------------------
            # Header parsing
            # ------------------------------------------------------------------
            if self._state == self._S_HEADER:
                if line == "":
                    # Blank line = end of headers, decide next state
                    if self._record_type == _TYPE_CONVERT:
                        self._state = self._S_CONTENT
                    else:
                        self._state = self._S_SKIP
                    continue

                lower_line = line.lower()
                if lower_line.startswith("warc-type:"):
                    self._record_type = (
                        lower_line.split(":", 1)[1].strip()
                    )
                elif lower_line.startswith("warc-target-uri:"):
                    self._record_url = line.split(":", 1)[1].strip()
                continue

            # ------------------------------------------------------------------
            # Content accumulation (conversion records)
            # ------------------------------------------------------------------
            if self._state == self._S_CONTENT:
                cleaned = normalize_line(line)
                if len(cleaned) >= _MIN_LINE_CHARS:
                    self._content_buf.append(cleaned)
                continue

            # SKIP state – do nothing with the line

        # End of stream – flush any dangling content
        if self._state == self._S_CONTENT:
            url, text = self._flush()
            if url and text:
                yield url, text
