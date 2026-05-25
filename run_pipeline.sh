#!/usr/bin/env bash
# =============================================================================
# run_pipeline.sh  –  Full Pipeline Execution Wrapper
# =============================================================================
# Convenience script that:
#   1. Exports environment variables for Hadoop.
#   2. Optionally sets up HDFS and uploads data.
#   3. Runs the Python driver (all 6 MapReduce jobs).
#   4. Downloads final outputs and prints a summary.
#
# Usage
# -----
#   bash run_pipeline.sh [--setup] [--top-n N] [--reducers R] [--dry-run]
#
# Flags
# -----
#   --setup      Run hdfs_setup.py first (upload data to HDFS).
#   --top-n N    Override top-N word count (default: 1000).
#   --reducers R Override number of reducers (default: 4).
#   --dry-run    Print commands only, do not execute.
#   --start-job N Resume from job number N (1-6).
#
# =============================================================================
set -euo pipefail

# ---------------------------------------------------------------------------
# Editable configuration
# ---------------------------------------------------------------------------
HADOOP_HOME="${HADOOP_HOME:-/usr/local/hadoop-3.4.2}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOCAL_DATA_DIR="${SCRIPT_DIR}/../Data"
HDFS_INPUT="/pipeline/input"
HDFS_OUTPUT_PREFIX="/pipeline"
FINAL_OUTPUT_LOCAL="${SCRIPT_DIR}/output"
TOP_N=1000
NUM_REDUCERS=4
DRY_RUN=""
RUN_SETUP=""
START_JOB=1

# ---------------------------------------------------------------------------
# Parse command-line arguments
# ---------------------------------------------------------------------------
while [[ $# -gt 0 ]]; do
    case "$1" in
        --setup)        RUN_SETUP="yes"; shift ;;
        --top-n)        TOP_N="$2"; shift 2 ;;
        --reducers)     NUM_REDUCERS="$2"; shift 2 ;;
        --dry-run)      DRY_RUN="--dry-run"; shift ;;
        --start-job)    START_JOB="$2"; shift 2 ;;
        *)              echo "Unknown option: $1"; exit 1 ;;
    esac
done

# ---------------------------------------------------------------------------
# Environment setup  (required by Hadoop CLI)
# ---------------------------------------------------------------------------
export JAVA_HOME="${JAVA_HOME:-$(dirname $(dirname $(readlink -f $(which java))))}"
export HADOOP_HOME
export PATH="${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin:${PATH}"
export HADOOP_CONF_DIR="${HADOOP_HOME}/etc/hadoop"
export HADOOP_STREAMING_JAR="${HADOOP_HOME}/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar"

echo "============================================================"
echo "  Big Data Analytics – MapReduce Pipeline Runner"
echo "  $(date '+%Y-%m-%d %H:%M:%S')"
echo "============================================================"
echo "  HADOOP_HOME     : ${HADOOP_HOME}"
echo "  LOCAL DATA      : ${LOCAL_DATA_DIR}"
echo "  HDFS INPUT      : ${HDFS_INPUT}"
echo "  TOP_N           : ${TOP_N}"
echo "  NUM_REDUCERS    : ${NUM_REDUCERS}"
echo "  START JOB       : ${START_JOB}"
echo "============================================================"

# ---------------------------------------------------------------------------
# Step 1: (Optional) HDFS setup and upload
# ---------------------------------------------------------------------------
if [[ -n "${RUN_SETUP}" ]]; then
    echo ""
    echo ">>> STEP 1: Setting up HDFS and uploading data …"
    python3 "${SCRIPT_DIR}/scripts/hdfs_setup.py" \
        --local-data-dir "${LOCAL_DATA_DIR}" \
        --hdfs-input-dir "${HDFS_INPUT}" \
        --start-hadoop \
        ${DRY_RUN}
else
    echo ""
    echo ">>> STEP 1: Skipping HDFS setup (pass --setup to enable)."
fi

# ---------------------------------------------------------------------------
# Step 2: Run the driver (all 6 jobs)
# ---------------------------------------------------------------------------
echo ""
echo ">>> STEP 2: Executing 6-job MapReduce pipeline …"
python3 "${SCRIPT_DIR}/scripts/driver.py" \
    --input           "${HDFS_INPUT}" \
    --output-prefix   "${HDFS_OUTPUT_PREFIX}" \
    --top-n           "${TOP_N}" \
    --num-reducers    "${NUM_REDUCERS}" \
    --start-from-job  "${START_JOB}" \
    ${DRY_RUN}

# ---------------------------------------------------------------------------
# Step 3: Download final output
# ---------------------------------------------------------------------------
if [[ -z "${DRY_RUN}" ]]; then
    echo ""
    echo ">>> STEP 3: Downloading final output from HDFS …"
    mkdir -p "${FINAL_OUTPUT_LOCAL}"
    hdfs dfs -getmerge "${HDFS_OUTPUT_PREFIX}/job6_out" \
        "${FINAL_OUTPUT_LOCAL}/final_ranking.tsv" 2>/dev/null || true
    hdfs dfs -getmerge "${HDFS_OUTPUT_PREFIX}/job3_out" \
        "${FINAL_OUTPUT_LOCAL}/word_length_stats.tsv" 2>/dev/null || true
    hdfs dfs -getmerge "${HDFS_OUTPUT_PREFIX}/job4_out" \
        "${FINAL_OUTPUT_LOCAL}/alphabet_distribution.tsv" 2>/dev/null || true
    hdfs dfs -getmerge "${HDFS_OUTPUT_PREFIX}/job5_out" \
        "${FINAL_OUTPUT_LOCAL}/top_words.tsv" 2>/dev/null || true

    echo ""
    echo "============================================================"
    echo "  PIPELINE FINISHED  –  Output files:"
    echo "    ${FINAL_OUTPUT_LOCAL}/final_ranking.tsv"
    echo "    ${FINAL_OUTPUT_LOCAL}/top_words.tsv"
    echo "    ${FINAL_OUTPUT_LOCAL}/word_length_stats.tsv"
    echo "    ${FINAL_OUTPUT_LOCAL}/alphabet_distribution.tsv"
    echo "============================================================"
    echo ""
    echo "  Preview – Top 20 Content Words (from final_ranking.tsv):"
    echo "  ----------------------------------------------------------"
    if [[ -f "${FINAL_OUTPUT_LOCAL}/final_ranking.tsv" ]]; then
        grep "CONTENT" "${FINAL_OUTPUT_LOCAL}/final_ranking.tsv" | \
            head -20 | \
            awk -F'\t' '{printf "  #%-4s %-25s count=%-10s len=%s\n", $1, $2, $3, $4}'
    else
        echo "  (file not found – check HDFS path)"
    fi
    echo "============================================================"
fi
