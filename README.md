# CommonCrawl WET MapReduce Text Analytics Pipeline

This repository contains a six-stage Hadoop Streaming pipeline that turns raw CommonCrawl WET files into structured text analytics. It cleans the crawl text, counts words, computes word-length and alphabet statistics, extracts the top-N terms, and produces a final ranked view that separates content words from stopwords.

## What This Project Does

The pipeline processes WET/WARC input in sequence:

1. Extract and clean text from raw WET records.
2. Aggregate corpus-wide word counts.
3. Compute word-length statistics.
4. Measure alphabet coverage from the word vocabulary.
5. Keep the top-N most frequent words.
6. Label the top words as `CONTENT` or `STOPWORD` and rank them.

The default dataset is about 21 GB of CommonCrawl WET files stored in HDFS. The code uses Hadoop Streaming, Python mappers/reducers, and a small set of utility modules for WARC parsing and stopword filtering.

## Repository Layout

`run_pipeline.sh` stays in the repository root as the main entry point. The Python orchestration and report material live under `scripts/`:

- `scripts/driver.py` runs the six Hadoop jobs in order.
- `scripts/hdfs_setup.py` prepares HDFS and uploads the local WET files.
- `scripts/test_local.py` runs the same mapper/reducer pairs locally without Hadoop.
- `scripts/report.md` contains the design report.
- `scripts/STEPS_AND_EXECUTION.md` records the step-by-step execution log.

The transformation logic itself lives in:

- `mappers/`
- `reducers/`
- `utils/`

Generated logs and outputs are created locally and should not be committed.

## Requirements

- Hadoop 3.4.2 installed locally.
- Java available in the shell environment.
- Python 3.8+ available as `python3`.
- The CommonCrawl WET files downloaded into `../Data` relative to this folder.

## Setup

1. Open a terminal in `MapReducePipeline/`.
2. Confirm Hadoop and Java are installed.
3. Make sure the WET files exist in `../Data`.
4. Start Hadoop and upload the data, or let the setup helper do it for you.

## How To Run

### 1. Test the pipeline locally

Run the mapper and reducer pairs on a small sample before using Hadoop:

```bash
python3 scripts/test_local.py --sample-files 2
```

### 2. Set up HDFS and upload data

If you want the helper to start Hadoop and push the data into HDFS:

```bash
python3 scripts/hdfs_setup.py \
    --local-data-dir ../Data \
    --hdfs-input-dir /pipeline/input \
    --start-hadoop
```

### 3. Run the full six-job pipeline

The root wrapper is the simplest way to execute everything:

```bash
bash run_pipeline.sh --setup --top-n 1000 --reducers 4
```

If the HDFS data is already loaded, you can skip `--setup`:

```bash
bash run_pipeline.sh --top-n 1000 --reducers 4
```

### 4. Resume or inspect the driver directly

The driver supports resuming from any job and dry-run mode:

```bash
python3 scripts/driver.py --start-from-job 4 --top-n 1000 --num-reducers 4
python3 scripts/driver.py --dry-run
```

## Outputs

When the pipeline finishes, the merged results are written to `output/` in the repository root:

- `output/final_ranking.tsv`
- `output/top_words.tsv`
- `output/word_length_stats.tsv`
- `output/alphabet_distribution.tsv`

These files are generated artifacts and should remain untracked.

## Notes

- Job 2 feeds Jobs 3, 4, and 5 in parallel branches.
- Job 6 consumes the top-N output from Job 5 and adds stopword labels.
- The pipeline is designed to be restartable from an intermediate stage if a job fails.

For a deeper explanation of the design, refer to `scripts/report.md`.