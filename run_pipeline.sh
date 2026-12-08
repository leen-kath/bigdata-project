#!/usr/bin/env bash
# Run the whole Netflix pipeline, step by step.
# Usage: ./run_pipeline.sh       -> run all steps
#        ./run_pipeline.sh 3     -> restart from step 3
set -euo pipefail
cd "$(dirname "$0")"

START=${1:-1}

# Onyxia credentials expire: take the fresh ones from the AWS profile
if command -v aws >/dev/null 2>&1 && aws configure list --profile default >/dev/null 2>&1; then
  eval "$(aws configure export-credentials --profile default --format env)"
fi

step() {
  local num=$1 name=$2; shift 2
  if [ "$num" -lt "$START" ]; then
    echo "--- Step $num: $name (skipped)"
    return
  fi
  echo "=== Step $num: $name ==="
  "$@"
}

step 1 "Upload raw CSV to bronze"   uv run python src/01_ingest.py
step 2 "Data quality report"        uv run python src/run_sql.py src/02_quality_report.sql
step 3 "Silver (DuckDB)"            uv run python src/run_sql.py src/03_silver.sql
step 4 "Gold star schema"           uv run python src/run_sql.py src/04_gold_model.sql
step 5 "Gold answer tables"         uv run python src/run_sql.py src/05_gold_answers.sql
step 6 "Gold model checks"          uv run python src/run_sql.py src/05b_model_check.sql
step 7 "Independent verification"   uv run python src/06_verify.py

echo "Pipeline finished at $(date '+%Y-%m-%d %H:%M:%S')"