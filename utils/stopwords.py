#!/usr/bin/env python3
"""
stopwords.py
============
A curated English stopword list plus a fast membership-test helper.

Stopwords are extremely frequent function words (articles, prepositions,
conjunctions, pronouns, auxiliary verbs …) that carry little independent
meaning in bag-of-words analyses.  They are used in Job 6 to produce a
*filtered* final ranking that surfaces content-bearing words.

Usage
-----
    from utils.stopwords import is_stopword, STOPWORDS

    if is_stopword("the"):
        ...                 # True
    if "hadoop" not in STOPWORDS:
        ...                 # True – domain term kept
"""

# ---------------------------------------------------------------------------
# Stopword set  (English, common web-text noise tokens included)
# ---------------------------------------------------------------------------

STOPWORDS: frozenset = frozenset({
    # Articles
    "a", "an", "the",
    # Conjunctions
    "and", "but", "or", "nor", "for", "yet", "so",
    "although", "because", "since", "while", "although",
    "though", "unless", "until", "when", "where", "whether",
    # Prepositions
    "about", "above", "across", "after", "against", "along",
    "among", "around", "at", "before", "behind", "below",
    "beneath", "beside", "between", "beyond", "by", "down",
    "during", "except", "for", "from", "in", "inside", "into",
    "near", "of", "off", "on", "onto", "out", "outside", "over",
    "past", "since", "through", "throughout", "to", "toward",
    "under", "underneath", "until", "up", "upon", "via",
    "with", "within", "without",
    # Pronouns
    "i", "me", "my", "myself", "we", "our", "ours", "ourselves",
    "you", "your", "yours", "yourself", "yourselves",
    "he", "him", "his", "himself", "she", "her", "hers", "herself",
    "it", "its", "itself", "they", "them", "their", "theirs",
    "themselves", "what", "which", "who", "whom",  "this", "that",
    "these", "those",
    # Auxiliary / modal verbs
    "am", "is", "are", "was", "were", "be", "been", "being",
    "have", "has", "had", "having", "do", "does", "did", "doing",
    "will", "would", "shall", "should", "may", "might", "must",
    "can", "could",
    # High-frequency web/noise tokens
    "also", "just", "more", "most", "other", "some", "such",
    "no", "not", "only", "same", "then", "than", "too", "very",
    "if", "as", "its", "into", "how", "all", "both", "each",
    "few", "any", "here", "there", "now", "again", "once",
    "further", "why", "however", "when", "where",
    "use", "used", "using", "http", "www", "com",
})


def is_stopword(word: str) -> bool:
    """
    Return True if *word* (case-insensitive) is a stopword.

    Parameters
    ----------
    word : str
        A single lowercased word token.

    Returns
    -------
    bool
    """
    return word.lower() in STOPWORDS
