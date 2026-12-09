# Big Data project: Netflix catalogue pipeline
 
ECE Paris, ING4 Data & AI, Big Data Framework course. Group Gr02.
 
## Authors
 
- SISON Kathleen
- HUANG Elodie
- LAMARRE Moira
 
## Prerequisites
 
- An Onyxia account (namespace `user-<name>`), with a **vscode-pyspark** service (Python 3.12+, Java and Spark included). S3 credentials are provided by Onyxia as `AWS_*` environment variables.
- [uv](https://docs.astral.sh/uv/) to install the dependencies (`duckdb`, `pandas`, `pyarrow`, `boto3`, `pyspark`), pinned in `pyproject.toml` / `uv.lock`.
- `kubectl` (already in Onyxia services) to run the pipeline as a Kubernetes Job.
 
## Dataset
 
- **Name:** Netflix Movies and TV Shows (`netflix_titles.csv`)
- **URL:** https://www.kaggle.com/datasets/shivamb/netflix-shows (author: Shivam Bansal)
- **License:** CC0: Public Domain
- **Download date:** 2026-12-07
- **Size:** 3.40 MB (3,399,671 bytes), 8,807 rows × 12 columns. SHA-256 `df1f4ad2…6f3f3`
- **Not in the repo** (git-ignored): log in to Kaggle → *Download* → put the zip in `data/Netflix.zip`.
 
## Problem statement
 
How did Netflix's catalogue change between 2016 and 2020? We answer three questions: how many movies and TV shows were added each year (Q1), which genres grew the most (Q2), and whether Netflix adds more recent content over time (Q3).
 
## S3 paths
 
Each Onyxia account has its own bucket: `BUCKET=$KUBERNETES_NAMESPACE` (never hard-coded).
 
| Layer | Path |
|---|---|
| Raw (bronze) | `s3://$BUCKET/bigdata_project/bronze/netflix_titles.csv` |
| Silver (DuckDB) | `s3://$BUCKET/bigdata_project/silver/netflix_clean.parquet` |
| Silver (Spark, alternative) | `s3://$BUCKET/bigdata_project/silver_spark/` |
| Gold | `s3://$BUCKET/bigdata_project/gold/` → `fact_title`, `dim_date`, `dim_genre`, `bridge_title_genre`, `q1_added_per_year`, `q2_genre_growth`, `q3_release_lag` (`.parquet`) |
 
## Reproduction
 
```bash
# 1. Setup (on an Onyxia vscode-pyspark service)
cd /home/onyxia/work
git clone https://github.com/leen-kath/bigdata-project.git && cd bigdata-project
uv sync
 
# 2. Upload the raw data to bronze (once)
uv run python src/01_ingest.py data/Netflix.zip
 
# 3. Run the whole pipeline: quality report → silver → gold → checks → verification
./run_pipeline.sh
 
# 4. Optional: Spark alternative and benchmark (writes src/benchmark.md)
uv run python src/03b_silver_spark.py
uv run python src/07_benchmark.py
```
 
| Step | Script | Output |
|---|---|---|
| 1 | `src/01_ingest.py` | raw CSV in bronze |
| 2 | `src/02_quality_report.sql` | counts of every data quality issue |
| 3 | `src/03_silver.sql` | silver Parquet (8,797 rows) |
| 4 | `src/04_gold_model.sql` | star schema |
| 5 | `src/05_gold_answers.sql` | Q1, Q2, Q3 tables |
| 6 | `src/05b_model_check.sql` | 6 integrity checks |
| 7 | `src/06_verify.py` | pandas recomputes Q1–Q3 from the raw CSV, OK/FAIL vs gold |
 
**Restart:** every step reads its input from S3 and overwrites its own output, so a failed run restarts from any step: `./run_pipeline.sh 4` (restarts at step 4). If S3 returns `403 InvalidAccessKeyId`, the Onyxia credentials have expired: restart the VSCode service.
 
**Run on the cluster (Kubernetes Job):**
```bash
kubectl create configmap netflix-s3-config \
  --from-literal=AWS_S3_ENDPOINT=$AWS_S3_ENDPOINT --from-literal=AWS_DEFAULT_REGION=${AWS_DEFAULT_REGION:-us-east-1}
kubectl create secret generic netflix-s3-credentials --from-literal=AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID \
  --from-literal=AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY --from-literal=AWS_SESSION_TOKEN=$AWS_SESSION_TOKEN
kubectl apply -f k8s/job.yaml
kubectl logs -f job/netflix-pipeline
```
The Job clones this repo, installs uv and runs `run_pipeline.sh` from step 2. To run it again: `kubectl delete job netflix-pipeline`, then `kubectl apply` again.
 