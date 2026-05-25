# Big Data Analytics – Assignment 01
# Steps & Execution Log
## All commands run to set up and execute the MapReduce Pipeline

---

## 0  Prerequisites Check

### 0.1  Verify Hadoop installation and version

```bash
hadoop version
```

**Expected output:**
```
Hadoop 3.4.2
Source code repository https://github.com/apache/hadoop.git ...
```

### 0.2  Verify Java is available

```bash
java -version
echo $JAVA_HOME
```

### 0.3  Inspect Hadoop configuration files

```bash
cat /usr/local/hadoop-3.4.2/etc/hadoop/core-site.xml
cat /usr/local/hadoop-3.4.2/etc/hadoop/hdfs-site.xml
cat /usr/local/hadoop-3.4.2/etc/hadoop/mapred-site.xml
cat /usr/local/hadoop-3.4.2/etc/hadoop/yarn-site.xml
```

**Key settings confirmed:**
- `fs.defaultFS = hdfs://localhost:9000`
- `dfs.replication = 1`  (single-node cluster)
- `mapreduce.framework.name = yarn`
- `hadoop.tmp.dir = /usr/local/hadoop-3.4.2/tmp`

### 0.4  Check data directory

```bash
du -sh ~/University/Big_Data_Analytics/Assignment_01/Data/
ls ~/University/Big_Data_Analytics/Assignment_01/Data/ | wc -l
file ~/University/Big_Data_Analytics/Assignment_01/Data/data-1496 | head
```

**Findings:**
- Total data: ~21 GB (99 WET/WARC files)
- File format: WARC Archive version 1.0 (CommonCrawl WET extraction)

---

## 1  Start Hadoop Daemons

### Option A – Automated (via run_pipeline.sh --setup)

```bash
cd ~/University/Big_Data_Analytics/Assignment_01/MapReducePipeline
bash run_pipeline.sh --setup --top-n 1000 --reducers 4
```

### Option B – Manual start

```bash
# Start HDFS (NameNode + DataNode)
start-dfs.sh

# Wait a few seconds for NameNode to leave safe mode
sleep 10

# Start YARN (ResourceManager + NodeManager)
start-yarn.sh

# Verify all daemons are running
jps
```

**Expected jps output:**
```
XXXX NameNode
XXXX DataNode
XXXX SecondaryNameNode
XXXX ResourceManager
XXXX NodeManager
XXXX Jps
```

### 1.1  Verify HDFS is accessible

```bash
hdfs dfs -ls /
```

**Expected:** Displays the root HDFS directory (may be empty initially).

---

## 2  HDFS Setup and Data Upload

### 2.1  Run the setup script

```bash
python3 hdfs_setup.py \
    --local-data-dir ../Data \
    --hdfs-input-dir /pipeline/input \
    --start-hadoop
```

**What it does:**
- Creates `/pipeline/input` and all intermediate output dirs on HDFS.
- Uploads all 99 WET files from `../Data/` to `/pipeline/input/`.
- Shows a progress bar and skips already-uploaded files (resume-safe).
- Verifies file counts after upload.

### 2.2  Verify upload

```bash
hdfs dfs -ls /pipeline/input | wc -l
hdfs dfs -du -s -h /pipeline/input
```

**Expected:**
- 99 files listed
- ~21 GiB of data on HDFS

---

## 3  Local Testing (Before Hadoop Execution)

### 3.1  Run the local test suite against 2 sample files

```bash
python3 test_local.py --sample-files 2
```

**What it does:**
- Reads 2 WET files from `../Data/`
- Pipes each job's input through `mapper | sort | reducer` locally
- Prints the first 15 lines of each job's output
- Confirms all 6 jobs run without errors

**Expected output summary:**
```
Job 1 output: doc_id → cleaned word sequence (one line per document)
Job 2 output: word → count (alphabetically sorted)
Job 3 output: length → total_count, distinct_words, avg_freq
Job 4 output: letter → weighted_count, percentage
Job 5 output: word → count (top-50 local test)
Job 6 output: rank → word, count, length, CONTENT|STOPWORD
```

---

## 4  Execute the Full Pipeline on Hadoop

### 4.1  Run all 6 MapReduce jobs

```bash
python3 driver.py \
    --input /pipeline/input \
    --output-prefix /pipeline \
    --top-n 1000 \
    --num-reducers 4
```

**Flags explained:**
- `--input /pipeline/input`      → HDFS directory with the uploaded WET files
- `--output-prefix /pipeline`    → parent for all intermediate/final outputs
- `--top-n 1000`                 → Job 5 will identify the 1000 most frequent words
- `--num-reducers 4`             → 4 reducer tasks per job

---

## 5  Job-by-Job Execution Details

### Job 1 – Text Extraction and Cleaning
- **Input:** `/pipeline/input` (raw WET files)
- **Output:** `/pipeline/job1_out`
- **Command internally:**
```bash
hadoop jar hadoop-streaming-3.4.2.jar \
  -D mapreduce.job.name=Job1_Text_Extraction_and_Cleaning \
  -D mapreduce.job.reduces=4 \
  -D mapreduce.map.output.compress=true \
  -files mapper1_clean.py,reducer1_clean.py,warc_parser.py,stopwords.py \
  -input  /pipeline/input \
  -output /pipeline/job1_out \
  -mapper  "python3 mapper1_clean.py" \
  -reducer "python3 reducer1_clean.py"
```
- **Output format:** `<doc_id_hash>\t<cleaned_word_sequence>`

### Job 2 – Word Count Aggregation
- **Input:** `/pipeline/job1_out`
- **Output:** `/pipeline/job2_out`
- **Output format:** `<word>\t<total_count>`

### Job 3 – Word Length Statistics
- **Input:** `/pipeline/job2_out`
- **Output:** `/pipeline/job3_out`
- **Output format:** `<length>\t<total_occurrences>\t<distinct_words>\t<avg_freq>`

### Job 4 – Alphabet Distribution Analysis
- **Input:** `/pipeline/job2_out`  ← fan-out from Job 2
- **Output:** `/pipeline/job4_out`
- **Output format:** `<letter>\t<total_weighted_count>\t<percentage>`

### Job 5 – Top-N Frequent Words
- **Input:** `/pipeline/job2_out`  ← fan-out from Job 2
- **Output:** `/pipeline/job5_out`
- **Output format:** `<word>\t<count>`  (top 1000 words, descending by count)
- **env:** `TOP_N=1000`

### Job 6 – Final Filtered Ranking
- **Input:** `/pipeline/job5_out`
- **Output:** `/pipeline/job6_out`
- **Output format:** `<rank>\t<word>\t<count>\t<length>\t<CONTENT|STOPWORD>`

---

## 6  Monitor Running Jobs

```bash
# Check YARN application status
yarn application -list

# Access ResourceManager Web UI
# Open browser → http://localhost:8088

# Access NameNode Web UI
# Open browser → http://localhost:9870
```

---

## 7  Retrieve and Inspect Outputs

### 7.1  Merge and download all outputs

```bash
mkdir -p output

# Final ranked output
hdfs dfs -getmerge /pipeline/job6_out output/final_ranking.tsv

# Top-N words
hdfs dfs -getmerge /pipeline/job5_out output/top_words.tsv

# Word length distribution
hdfs dfs -getmerge /pipeline/job3_out output/word_length_stats.tsv

# Alphabet distribution
hdfs dfs -getmerge /pipeline/job4_out output/alphabet_distribution.tsv
```

### 7.2  Preview top content words

```bash
grep "CONTENT" output/final_ranking.tsv | head -20
```

### 7.3  Preview alphabet distribution

```bash
cat output/alphabet_distribution.tsv
```

### 7.4  Preview word length statistics

```bash
sort -t$'\t' -k1 -n output/word_length_stats.tsv | head -30
```

---

## 8  Troubleshooting

### HDFS not reachable

```bash
# Quick fix: format NameNode (WARNING: deletes all HDFS data)
hdfs namenode -format -force
start-dfs.sh
```

### NameNode in safe mode

```bash
hdfs dfsadmin -safemode leave
```

### Job exits with Python import error

```bash
# Verify utils files are distributed correctly
# Check that -files flag in driver.py includes all utils/*.py files
# Test locally first:
python3 test_local.py --sample-files 1
```

### Out of disk space during shuffle

```bash
# Check disk usage
df -h /usr/local/hadoop-3.4.2/tmp
# Increase compress buffer or reduce block size
# Map output compression is already enabled in driver.py
```

### Job 5 reducer receives too many candidates

```bash
# Reduce local top-N if memory is tight
TOP_N=500 python3 driver.py --top-n 500
```

---

## 9  Stop Hadoop After Completion

```bash
stop-yarn.sh
stop-dfs.sh
jps   # Should show only 'Jps' process
```

---

## 10  File Structure Reference

```
MapReducePipeline/
├── mappers/
│   ├── mapper1_clean.py       # Job 1: WARC → cleaned doc text
│   ├── mapper2_wordcount.py   # Job 2: doc text → word tokens
│   ├── mapper3_wordlen.py     # Job 3: word→count → length buckets
│   ├── mapper4_alphabet.py    # Job 4: word→count → per-char counts
│   ├── mapper5_topn.py        # Job 5: local top-N min-heap
│   └── mapper6_filter.py      # Job 6: stopword flag + reverse sort key
├── reducers/
│   ├── reducer1_clean.py      # Job 1: consolidate partial documents
│   ├── reducer2_wordcount.py  # Job 2: sum word counts
│   ├── reducer3_wordlen.py    # Job 3: aggregate length stats
│   ├── reducer4_alphabet.py   # Job 4: sum letter counts + percentage
│   ├── reducer5_topn.py       # Job 5: global top-N selection
│   └── reducer6_filter.py     # Job 6: assign ranks by category
├── utils/
│   ├── warc_parser.py         # WARC stream parser / text cleaner
│   └── stopwords.py           # English stopword set
├── driver.py                  # Pipeline orchestrator (main entry point)
├── hdfs_setup.py              # HDFS init + data upload
├── run_pipeline.sh            # Shell wrapper (start → upload → run → download)
├── test_local.py              # Local (no-Hadoop) unit test runner
├── STEPS_AND_EXECUTION.md     # This file
└── report.md                  # Pipeline design report
```

---

*Document generated as part of Big Data Analytics – Assignment 01*
*Author: [Student Name] | Date: 2026-03-06*
