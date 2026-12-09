# Big Data project: Netflix catalogue pipeline

ECE Paris, ING4 Data & AI, Big Data Framework course. Group Gr02.

## Authors

The project was made by three students.

- SISON Kathleen
- HUANG Elodie
- LAMARRE Moira

## Prerequisites

You need these tools to run the project.

- An Onyxia account (namespace `user-<name>`) with a **vscode-pyspark** service (Python 3.12+, Java and Spark included).
- [uv](https://docs.astral.sh/uv/) to install the dependencies (`duckdb`, `pandas`, `pyarrow`, `boto3`, `pyspark`), pinned in `pyproject.toml` and `uv.lock`.
- `kubectl` (already in Onyxia services) to run the pipeline as a Kubernetes Job.

## Dataset

We use one public CSV file from Kaggle.

- **Name:** Netflix Movies and TV Shows (`netflix_titles.csv`)
- **URL:** https://www.kaggle.com/datasets/shivamb/netflix-shows (author: Shivam Bansal)
- **License:** CC0: Public Domain
- **Download date:** 2026-12-07
- **Size:** 3.40 MB (3,399,671 bytes), 8,807 rows × 12 columns
- **Not in the repo** (git-ignored): log in to Kaggle, click *Download*, unzip the file and put `netflix_titles.csv` in the `data/` folder.

## Problem statement

How did Netflix's catalogue change between 2016 and 2020? We answer three questions: how many movies and TV shows were added each year (Q1), which genres grew the most (Q2), and whether Netflix adds more recent content over time (Q3).

## S3 paths

Each Onyxia account has its own bucket, so the bucket name is never written in the code: `BUCKET=$KUBERNETES_NAMESPACE`.

| Layer | Path |
|---|---|
| Raw (bronze) | `s3://$BUCKET/bigdata_project/bronze/netflix_titles.csv` |
| Silver (DuckDB) | `s3://$BUCKET/bigdata_project/silver/netflix_clean.parquet` |
| Silver (Spark, alternative) | `s3://$BUCKET/bigdata_project/silver_spark/` |
| Gold | `s3://$BUCKET/bigdata_project/gold/` → `fact_title`, `dim_date`, `dim_genre`, `bridge_title_genre`, `q1_added_per_year`, `q2_genre_growth`, `q3_release_lag` (`.parquet`) |

## Reproduction

These commands run the whole project on an Onyxia vscode-pyspark service.

```bash
# 1. Setup
cd /home/onyxia/work
git clone https://github.com/leen-kath/bigdata-project.git && cd bigdata-project
uv sync

# 2. Run the whole pipeline (needs data/netflix_titles.csv)
./run_pipeline.sh

# 3. Optional: Spark alternative and benchmark (writes src/benchmark.md)
uv run python src/03b_silver_spark.py
uv run python src/07_benchmark.py
```

| Step | Script | Output |
|---|---|---|
| 1 | `src/01_ingest.py` | raw CSV in bronze |
| 2 | `src/02_quality_report.sql` | counts of every data quality issue |
| 3 | `src/03_silver.sql` | silver Parquet (8,797 rows) |
| 4 | `src/04_gold_model.sql` | star schema |
| 5 | `src/05_gold_answers.sql` | Q1, Q2 and Q3 tables |
| 6 | `src/05b_model_check.sql` | 6 integrity checks |
| 7 | `src/06_verify.py` | pandas recomputes Q1 to Q3 from the raw CSV, OK/FAIL against gold |

**Restart:** each step reads its input from S3 and overwrites its own output, so after an error you can restart from any step, for example `./run_pipeline.sh 4`. If S3 returns `InvalidAccessKeyId`, the Onyxia credentials have expired: copy the AWS CLI script from Onyxia (Data storage → ⚙️) into the terminal, then run the step again.

**Run on the cluster (Kubernetes Job):** the Job clones this repo, installs uv and runs `run_pipeline.sh` from step 2 (the raw CSV is already in bronze).

```bash
# credentials expire: load fresh ones from the Onyxia AWS profile first
eval "$(aws configure export-credentials --profile default --format env)"
kubectl create configmap netflix-s3-config \
  --from-literal=AWS_S3_ENDPOINT=$AWS_S3_ENDPOINT --from-literal=AWS_DEFAULT_REGION=us-east-1 \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic netflix-s3-credentials --from-literal=AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID \
  --from-literal=AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY --from-literal=AWS_SESSION_TOKEN=$AWS_SESSION_TOKEN \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f k8s/job.yaml
kubectl logs -f job/netflix-pipeline
```

To run the Job again: `kubectl delete job netflix-pipeline`, then run the commands above again.