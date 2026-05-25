# Big Data Analytics – Assignment 02
## Distributed Text Analytics using Web Crawl Data

**Course:** Big Data Analytics  
**Name:** Ayaan Khan
**Roll Number:** 22i-0832
**Section:** CS-A

---

## 0  How to Run

### Prerequisites

1. Hadoop 3.4.2 installed at `/usr/local/hadoop-3.4.2`
2. Python 3.8+ available as `python3`
3. WET data files in `../Data/` (relative to `MapReducePipeline/`)

### Quick Start

```bash
cd MapReducePipeline/

# 1. Test locally (no Hadoop required)
python3 test_local.py --sample-files 2

# 2. Start Hadoop + upload data to HDFS + run all 6 jobs
bash run_pipeline.sh --setup --top-n 1000 --reducers 4

# 3. Check final output
grep CONTENT output/final_ranking.tsv | head -30
```

### Resume from a specific job

```bash
python3 driver.py --start-from-job 4 --top-n 1000 --num-reducers 4
```

### Dry-run (inspect commands without executing)

```bash
python3 driver.py --dry-run
```

---


## 1  Executive Summary

This report documents the design and implementation of a six-stage Hadoop
MapReduce pipeline that transforms 21 GB of raw CommonCrawl web text into
structured linguistic analytics.  Starting from unprocessed WARC/WET archive
files, the pipeline progressively refines the data through cleaning,
aggregation, statistical analysis, and filtered ranking.

The pipeline runs as six discrete MapReduce jobs orchestrated by a Python
driver that submits each job sequentially and uses HDFS as the staging area
between stages.  All code is written in Python (PEP 8 compliant) and
executed via Hadoop Streaming.

**Measured execution times on a single-node 21 GB Hadoop cluster:**

| Job | Name | Time |
|-----|------|------|
| 1 | Text Extraction & Cleaning | 33.6 min |
| 2 | Word Count Aggregation | 60.4 min |
| 3 | Word Length Statistics | 1.1 min |
| 4 | Alphabet Distribution | 2.7 min |
| 5 | Top-N Frequent Words | 0.5 min |
| 6 | Final Filtered Ranking | 0.4 min |
| **Total** | | **~99 min** |

---


## 2  Dataset Description

### 2.1  CommonCrawl WET Format

The input files are **WET (Web Extracted Text)** files produced by
CommonCrawl's November 2015 crawl (`CC-MAIN-2015-48`).  WET files contain
plain-text extractions of web pages in WARC (Web ARChive) format.

**WARC record structure (example):**

```
WARC/1.0
WARC-Type: conversion
WARC-Target-URI: http://example.com/page
WARC-Date: 2015-11-25T00:13:01Z
WARC-Record-ID: <urn:uuid:...>
Content-Type: text/plain
Content-Length: 312

This is the extracted plain text content of the web page.
Multiple lines of text follow the blank-line header separator.
Links, navigation menus, and JavaScript have been stripped.

WARC/1.0
WARC-Type: conversion
...
```

**Key parsing challenges handled by the pipeline:**
- Hadoop splits files at arbitrary byte boundaries, potentially bisecting WARC records.
- The `warcinfo` record type (first in each file) must be skipped.
- Non-ASCII characters, HTML entities, and embedded URLs must be stripped.

### 2.2  Dataset Statistics

| Metric | Value |
|--------|-------|
| Total files | 99 |
| Total size (HDFS) | 21 GB |
| File format | WARC/WET (WARC 1.0) |
| Crawl source | CommonCrawl CC-MAIN-2015-48 |
| Content languages | Predominantly English |
| Total words processed (Job 2) | ~3.7 billion tokens |
| Unique words discovered | ~4 million distinct types |

---

## 3  Pipeline Architecture

### 3.1  Design Rationale

The pipeline is designed as an **assembly-line** where each job adds
analytical value to the data:

1. **Jobs 1–2** handle raw data ingestion and word frequency computation.
2. **Jobs 3–4–5** perform three independent analyses branching from the word-count stage (fan-out pattern).
3. **Job 6** synthesises the final filtered ranking from Job 5's top-N candidates.

Using HDFS as the inter-job staging layer ensures fault tolerance:
if any stage fails, the pipeline can be resumed from that stage using
`driver.py --start-from-job N`.

### 3.2  Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│  HDFS: /pipeline/input  (99 raw WET files, ~21 GB)              │
└─────────────────┬───────────────────────────────────────────────┘
                  │
          ┌───────▼────────────────────────────────────────────┐
          │  JOB 1 – Text Extraction & Cleaning                 │
          │  mapper1_clean.py → reducer1_clean.py               │
          │  Output: doc_id → cleaned word sequence             │
          └───────┬────────────────────────────────────────────┘
                  │  /pipeline/job1_out
          ┌───────▼────────────────────────────────────────────┐
          │  JOB 2 – Word Count Aggregation                     │
          │  mapper2_wordcount.py → reducer2_wordcount.py       │
          │  Output: word → total_count                         │
          └───┬──────────────┬────────────────────┬────────────┘
              │ /pipeline/job2_out (fan-out to 3 branches)      │
              │              │                    │
  ┌───────────▼───┐  ┌───────▼───────┐  ┌────────▼──────────┐
  │  JOB 3        │  │  JOB 4        │  │  JOB 5            │
  │  Word Length  │  │  Alphabet     │  │  Top-N Words      │
  │  Statistics   │  │  Distribution │  │  (Top 1000)       │
  └───────────────┘  └───────────────┘  └────────┬──────────┘
   /pipeline/job3_out /pipeline/job4_out          │
                                                  │ /pipeline/job5_out
                                          ┌───────▼────────────────┐
                                          │  JOB 6                 │
                                          │  Final Filtered        │
                                          │  Ranking               │
                                          └───────────────────────┘
                                           /pipeline/job6_out
```

> **Fan-out pattern explanation:** Jobs 3, 4, and 5 all consume Job 2's
> output independently. This is a standard big-data pipeline pattern where
> the same computed intermediate result is reused across multiple analytical
> branches.  Job 6 then consumes Job 5's output to produce the final result.

---

## 4  Job Descriptions

### 4.1  Job 1 – Text Extraction and Cleaning

| Attribute | Detail |
|-----------|--------|
| **Input** | Raw WET/WARC files from HDFS `/pipeline/input` |
| **Mapper** | `mapper1_clean.py` |
| **Reducer** | `reducer1_clean.py` |
| **Output** | `/pipeline/job1_out` |
| **Output format** | `<doc_id_hash>TAB<cleaned_word_sequence>` |

**Mapper logic:**  
The `WARCStreamParser` in `utils/warc_parser.py` implements a four-state
finite-state machine (INIT → HEADER → CONTENT → SKIP) to parse raw WARC
records line by line.  Only `conversion` records (web page text) are
processed; `warcinfo` records are silently skipped.

Each document's text body undergoes five normalisation steps:
1. Unicode NFKD normalisation (handles ligatures, full-width chars)
2. ASCII encoding with `ignore` (drops remaining non-ASCII)
3. Lower-case conversion
4. Replacement of all non-alphabetic characters with spaces
5. Whitespace compression

The URL (WARC-Target-URI) is hashed to a 12-hex-character doc ID to keep
keys compact during the shuffle phase.

**Reducer logic:**  
Consolidates partial word sequences for the same doc ID (handles records
bisected across Hadoop block boundaries).  Acts as a pass-through for most
documents.

**Sample Input (one WARC extract):**
```
WARC/1.0
WARC-Type: conversion
WARC-Target-URI: http://example.com/hadoop-intro
Content-Length: 85

Hadoop is a powerful distributed processing framework for Big Data analytics.
```

**Sample Output (Job 1):**
```
f3a1b2c4d5e6	hadoop is a powerful distributed processing framework for big data analytics
```

---

### 4.2  Job 2 – Word Count Aggregation

| Attribute | Detail |
|-----------|--------|
| **Input** | `/pipeline/job1_out` (doc_id → cleaned text) |
| **Mapper** | `mapper2_wordcount.py` |
| **Reducer** | `reducer2_wordcount.py` |
| **Output** | `/pipeline/job2_out` |
| **Output format** | `<word>TAB<total_count>` |

**Mapper logic:**  
Reads each `doc_id → word_sequence` line, splits on whitespace, and emits
`word\t1` for every token.  No additional cleaning is performed (Job 1 has
already pre-processed the text).

**Reducer logic:**  
The canonical word-count reducer.  Aggregates all partial counts for each
unique word and emits the final corpus frequency.

**Sample Input:**
```
f3a1b2c4d5e6	hadoop is a powerful distributed processing framework for big data analytics
a9b8c7d6e5f4	big data systems require distributed computing frameworks like hadoop
```

**Sample Output (Job 2):**
```
analytics	1
big	2
computing	1
data	2
distributed	2
for	1
frameworks	1
hadoop	2
is	1
like	1
powerful	1
processing	1
require	1
systems	1
```

---

### 4.3  Job 3 – Word Length Statistics

| Attribute | Detail |
|-----------|--------|
| **Input** | `/pipeline/job2_out` (word → count) |
| **Mapper** | `mapper3_wordlen.py` |
| **Reducer** | `reducer3_wordlen.py` |
| **Output** | `/pipeline/job3_out` |
| **Output format** | `<length>TAB<total_occurrences>TAB<distinct_words>TAB<avg_freq>` |

**Mapper logic:**  
For each `word → count` pair, emits `len(word) → count → 1` to bucket the
word's contribution into its length category.

**Reducer logic:**  
Groups by word length, summing total occurrences and distinct-word markers.
Computes `avg_freq = total_occurrences / distinct_words`.

**Actual Output (Job 3) – sorted by length:**
```
length  total_occurrences  distinct_words  avg_freq
2       340533398          676             503747.63
3       429233888          17576           24421.59
4       450835562          303716          1484.40
5       345784376          764310          452.41
6       302982807          1276559         237.34
7       275125777          1620452         169.78
8       205729423          1772184         116.09
9       127899678          1721195         74.31
10      89205993           1667102         53.51
11      55009661           1428137         38.52
12      29513467           1225172         24.09
13      19054191           1010702         18.85
14      9830336            826346          11.90
15      5820690            661680          8.80
16      3985449            513394          7.76
```

*Interpretation:* 4-letter words dominate by total occurrence count (450M).
2-letter words have extremely high average frequency (503,747 per type)
because there are only 676 distinct 2-letter words and they include common
stopwords ("at", "be", "do", "in", "is", "of", "on", "to", etc.).  Longer
words (8+) have the most distinct types but appear far less often per word.

---

### 4.4  Job 4 – Alphabet Distribution Analysis

| Attribute | Detail |
|-----------|--------|
| **Input** | `/pipeline/job2_out` (word → count) ← fan-out from Job 2 |
| **Mapper** | `mapper4_alphabet.py` |
| **Reducer** | `reducer4_alphabet.py` |
| **Output** | `/pipeline/job4_out` |
| **Output format** | `<letter>TAB<total_weighted_count>TAB<percentage>` |

**Mapper logic:**  
For each `word → count` pair, emits `char → count` for every **unique**
letter in the word (unique per word to measure *vocabulary coverage* rather
than raw character occurrence count).  Weighted by word corpus frequency.

**Reducer logic:**  
Accumulates all letter counts in memory (only 26 letters), computes the
grand total, then emits each letter's count and percentage share.

**Actual Output (Job 4) – sorted by percentage:**
```
letter  weighted_count   pct_of_words
e       1305594234       29.95
r       896692106        35.46
t       1006438905       34.42
n       863051021        34.13
o       980666965        32.13
s       881788078        28.89
a       1035721145       23.76
i       911043187        20.90
l       581529837        19.89
c       512586481        16.79
d       480259357        16.43
h       457630189        15.65
p       358666392        12.27
g       313043928        10.25
f       259328303        10.25
b       254731647        10.07
u       431302161        9.89
m       397449905        9.12
w       216786745        7.10
v       178000985        7.04
y       254568421        5.84
k       147779321        4.84
j       45838762         1.81
x       39204558         1.34
z       31250745         1.24
q       24089170         0.55
```

*Interpretation:* The letter 'e' appears in ~30% of all distinct word types,
consistent with English linguistic research.  The high percentage for 'r',
't', 'n' reflects their prevalence in common function words and short words
that dominate web text.  'q', 'z', 'x', 'j' appear in fewer than 2% of word
types as expected for low-frequency English letters.

---

### 4.5  Job 5 – Top-N Frequent Words Identification

| Attribute | Detail |
|-----------|--------|
| **Input** | `/pipeline/job2_out` (word → count) ← fan-out from Job 2 |
| **Mapper** | `mapper5_topn.py` |
| **Reducer** | `reducer5_topn.py` |
| **Output** | `/pipeline/job5_out` |
| **Output format** | `<word>TAB<count>` (top 1000, descending by count) |
| **Config** | `TOP_N=1000` (set via environment variable) |

**Two-phase Top-N Algorithm:**  

*Phase 1 (mapper):*  
Each mapper independently maintains a min-heap of capacity N (1000).  For
every `word → count` pair, if the count exceeds the heap's current minimum,
it replaces that entry.  At mapper close, all N heap entries are emitted
with the constant key `TOPN_CANDIDATE` so they all route to a single reducer.

*Phase 2 (reducer):*  
Collects all mapper candidates (~N × num_mappers entries), sorts descending
by count, and emits the global top-N words.

**Actual Output (Job 5, top 20 entries):**
```
word    count
the     72582732
to      46404530
and     44459630
of      39985178
in      30616338
for     22166959
on      16459398
is      15834634
you     14280756
by      13519272
with    13078942
that    11923481
are     7901070
at      9666549
this    9451272
from    8903941
be      7569273
new     7547079
have    7412381
as      7234912
```

*Observation:* The top words are overwhelmingly English stopwords ("the",
"to", "and", "of" alone account for over 200 million occurrences). The
highest-frequency genuine content word is **"new"** at rank 18 (7.5M).
Job 6 separates these two categories.

---

### 4.6  Job 6 – Final Filtered Analytical Ranking

| Attribute | Detail |
|-----------|--------|
| **Input** | `/pipeline/job5_out` (top-1000 words) |
| **Mapper** | `mapper6_filter.py` |
| **Reducer** | `reducer6_filter.py` |
| **Output** | `/pipeline/job6_out` |
| **Output format** | `<rank>TAB<word>TAB<count>TAB<length>TAB<CONTENT\|STOPWORD>` |

**Mapper logic:**  
For each top-N word, the mapper:
1. Looks up the word in the stopword list (`utils/stopwords.py`).
2. Attaches the word's character length.
3. Generates a **reverse sort key** (`SORT_MAX − count`, zero-padded) so
   Hadoop's native ascending sort delivers words to the reducer in descending
   frequency order without requiring a custom comparator.

**Reducer logic:**  
Assigns independent rank counters for `CONTENT` and `STOPWORD` categories
and emits the final annotated ranking.

**Actual Output (Job 6) – top content words and top stopwords:**
```
rank    word        count      len  category
--- TOP CONTENT WORDS ---
1       new         7547079    3    CONTENT
2       view        5074306    4    CONTENT
3       news        4926916    4    CONTENT
4       one         4140138    3    CONTENT
5       like        2885338    4    CONTENT
6       site        2748031    4    CONTENT
7       see         2589247    3    CONTENT
8       shop        2589191    4    CONTENT
9       please      2306576    6    CONTENT
10      forum       2093768    5    CONTENT
11      service     2070760    7    CONTENT
12      state       2069277    5    CONTENT
13      online      2056587    6    CONTENT
14      reply       1948805    5    CONTENT
15      products    1806824    8    CONTENT
--- TOP STOPWORDS ---
1       you         14280756   3    STOPWORD
2       at          9666549    2    STOPWORD
3       are         7901070    3    STOPWORD
4       be          7569273    2    STOPWORD
5       about       5762586    5    STOPWORD
6       but         4000519    3    STOPWORD
7       has         3298807    3    STOPWORD
8       am          3147490    2    STOPWORD
9       do          3050790    2    STOPWORD
10      so          2871845    2    STOPWORD
```

*Note:* The presence of "view", "site", "shop", "forum", "reply" at the top
of content words reflects the web-crawl nature of the data — these are
predominant navigation and UI terms on 2015 web pages.  "new" and "news"
rank highest, confirming the prevalence of news and media sites in the crawl.

The full 1,000-entry ranked output is saved in `output/final_ranking.tsv`
(874 CONTENT words + 126 STOPWORD words).

---

## 5  Hadoop Streaming Configuration

All jobs use the following settings passed as `-D` flags:

| Parameter | Value | Purpose |
|-----------|-------|---------|
| `mapreduce.job.reduces` | 4 | Number of reduce tasks per job |
| `mapreduce.map.memory.mb` | 1024 | Memory per mapper task |
| `mapreduce.reduce.memory.mb` | 2048 | Memory per reducer task |
| `mapreduce.map.output.compress` | true | Compress intermediate map output |
| `mapreduce.map.output.compress.codec` | GzipCodec | Gzip for intermediate data |

Enabling map output compression reduces the volume of data shuffled across
the network between mappers and reducers — particularly important for
Jobs 1 and 2, which handle multi-gigabyte intermediate word token data.

**Distributed files:**  
The `-files` flag ships all mapper, reducer, and utility Python files to
each worker node's local working directory, so imports resolve correctly
without requiring a shared filesystem or Python package installation.

---

## 6  Distributed Processing Behaviour

### 6.1  Mapper parallelism

Hadoop assigns one mapper per input split.  With the default block size
(128 MB) and 21 GB of input data, approximately **168 mapper tasks** run in
parallel for Job 1.

### 6.2  Reducer parallelism

Four reducer tasks are configured for most jobs.  Hadoop's default hash
partitioner distributes keys evenly across reducers.

**Exception – Job 5:**  
All mapper candidates for Top-N use the constant key `TOPN_CANDIDATE`,
routing all output to a **single reducer**.  This is intentional: the global
Top-N can only be computed by a single reducer that sees all mapper
candidates.  The bottleneck is minimal because each mapper emits at most N
entries (1000) — so the single reducer receives at most `num_mappers × 1000`
rows, typically < 200 000 rows.

### 6.3  Data volume through the pipeline

| Stage | Actual size |
|-------|-------------|
| Raw WET input | 21 GB (99 files) |
| Job 1 output (cleaned docs) | 16.3 GB |
| Job 2 output (word counts) | ~1.2 GB (deleted after Job 5) |
| Job 3 output (length stats) | 894 B (39 rows) |
| Job 4 output (alphabet) | 455 B (26 rows) |
| Job 5 output (top-1000) | 14 KB (1,000 words) |
| Job 6 output (ranked) | 27 KB (1,000 ranked entries) |

The steep reduction from ~21 GB to ~500 MB between Jobs 1→2 demonstrates
the power of the MapReduce word-count aggregation pattern.

---

## 7  WARC Parser Design

The `WARCStreamParser` class (`utils/warc_parser.py`) uses a four-state FSM:

```
         ┌─────────────────────────────────┐
         │   INIT                          │
         │   Discard lines until a         │
         │   WARC/1.0 boundary is seen     │
         │   (handles mid-split entry)      │
         └───────────────┬─────────────────┘
                         │ sees "WARC/1.0"
                         ▼
         ┌─────────────────────────────────┐
         │   HEADER                        │
         │   Parse header lines:           │
         │   - WARC-Type → record_type     │
         │   - WARC-Target-URI → URL       │
         └────────────┬────────────────────┘
                      │ sees blank line
           ┌──────────┴──────────┐
 type=conversion          type≠conversion
           │                     │
           ▼                     ▼
   ┌───────────────┐     ┌───────────────┐
   │   CONTENT     │     │   SKIP        │
   │   Accumulate  │     │   Discard all │
   │   text body   │     │   content     │
   └───────────────┘     └───────────────┘
```

When a new `WARC/1.0` line appears while in the CONTENT state, the
accumulated buffer is yielded as `(url, cleaned_text)` before resetting.

---

## 8  Stopword Filtering

The `utils/stopwords.py` module contains a curated set of 130+ English
function words covering:
- Articles (a, an, the)
- Conjunctions (and, but, or, …)
- Prepositions (in, on, at, by, for, …)
- Pronouns (I, you, they, …)
- Auxiliary verbs (is, are, have, will, …)
- Common web noise tokens (http, www, com)

Job 6 uses this list to separate top-N words into `CONTENT` and `STOPWORD`
categories, enabling meaningful vocabulary analysis.

---

## 9  Storage Optimisation

Given initial concerns about storage constraints, the following optimisations
were applied:

| Technique | Impact |
|-----------|--------|
| Map output compression (GzipCodec) | Reduces shuffle data ~3–5× |
| HDFS replication factor = 1 | Single copy of data (pseudo-distributed) |
| Incremental upload with skip-existing | Supports interrupted transfers |
| `hdfs_rm` before each job output | Prevents stale output accumulation |
| resume flag `--start-from-job` | Avoids re-running completed stages |

The filesystem confirmed 887 GB available on `/dev/sdc` (WSL virtual disk).
Map output compression (GzipCodec) was critical: Job 2 produced 7.36 TB of
raw map output tokens but only 227 MB materialized after compression — a
~32× reduction in shuffle I/O.

### 9.2  Intermediate Cleanup

To prevent HDFS from growing unboundedly, the driver automatically deletes
intermediate outputs once they are no longer needed:
- `job1_out` (16.3 GB) deleted after Job 2 succeeds
- `job2_out` deleted after Job 5 succeeds

This kept peak HDFS usage under ~18 GB during the run.

---


