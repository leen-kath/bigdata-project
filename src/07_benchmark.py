import os
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).parent))
from run_sql import connect  # noqa: E402  (DuckDB connection with Onyxia S3 credentials)

LOCAL = "--local" in sys.argv
RUNS_ENGINE, RUNS_READ = 3, 5
NAMESPACE = os.environ.get("KUBERNETES_NAMESPACE", "<unknown>")
BUCKET = os.environ.get("BUCKET", NAMESPACE)
ROOT = Path(__file__).resolve().parent.parent

if LOCAL:
    RAW = "data/netflix_titles.csv"
    SILVER_DUCK = "data/silver_duckdb.parquet"
    SILVER_SPARK = "data/silver_spark"
else:
    base = f"s3://{BUCKET}/bigdata_project"
    RAW = f"{base}/bronze/netflix_titles.csv"
    SILVER_DUCK = f"{base}/silver/netflix_clean.parquet"
    SILVER_SPARK = f"{base}/silver_spark"


def timed_runs(cmd, n, env=None):
    times = []
    for i in range(n):
        t = time.perf_counter()
        subprocess.run(cmd, check=True, cwd=ROOT, env=env,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        times.append(time.perf_counter() - t)
        print(f"    run {i + 1}: {times[-1]:.2f} s")
    return times


def object_size(path: str) -> int:
    if LOCAL:
        p = ROOT / path
        return sum(f.stat().st_size for f in p.rglob("*.parquet")) if p.is_dir() else p.stat().st_size
    import boto3
    endpoint = os.environ["AWS_S3_ENDPOINT"]
    s3 = boto3.client("s3", endpoint_url=endpoint if endpoint.startswith("http") else "https://" + endpoint,
                      aws_session_token=os.environ.get("AWS_SESSION_TOKEN"))
    prefix = path.split(f"{BUCKET}/", 1)[1]
    objs = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix).get("Contents", [])
    return sum(o["Size"] for o in objs if o["Key"].endswith((".csv", ".parquet")))


def main() -> None:
    os.chdir(ROOT)
    run_at = datetime.now(ZoneInfo("Europe/Paris"))
    print("=" * 70)
    print(f"Onyxia namespace : {NAMESPACE}")
    print(f"Run at           : {run_at:%Y-%m-%d %H:%M:%S %Z}")
    print(f"Mode             : {'local files' if LOCAL else 'S3'}")
    print("=" * 70)

    # ---- 1. Engines -------------------------------------------------------
    env = dict(os.environ)
    if LOCAL:
        sql = (ROOT / "src/03_silver.sql").read_text()
        sql = sql.replace("s3://${BUCKET}/bigdata_project/silver/netflix_clean.parquet", SILVER_DUCK)
        tmp = tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False)
        tmp.write(sql)
        tmp.close()
        duck_cmd = [sys.executable, "src/run_sql.py", tmp.name]
        env["RAW_PATH"] = RAW
        spark_cmd = [sys.executable, "src/03b_silver_spark.py", "--local"]
    else:
        duck_cmd = [sys.executable, "src/run_sql.py", "src/03_silver.sql"]
        spark_cmd = [sys.executable, "src/03b_silver_spark.py"]

    print("\n[1] Silver with DuckDB")
    duck_t = timed_runs(duck_cmd, RUNS_ENGINE, env)
    print("[1] Silver with PySpark")
    spark_t = timed_runs(spark_cmd, RUNS_ENGINE, env)

    # ---- 2. Same output? --------------------------------------------------
    con = connect()
    spark_glob = f"{SILVER_SPARK}/*.parquet"
    duck_rel = f"read_parquet('{SILVER_DUCK}')"
    spark_rel = f"read_parquet('{spark_glob}')"
    n_duck = con.sql(f"SELECT count(*) FROM {duck_rel}").fetchall()[0][0]
    n_spark = con.sql(f"SELECT count(*) FROM {spark_rel}").fetchall()[0][0]
    only_duck = con.sql(f"SELECT count(*) FROM (SELECT * FROM {duck_rel} EXCEPT ALL SELECT * FROM {spark_rel})").fetchall()[0][0]
    only_spark = con.sql(f"SELECT count(*) FROM (SELECT * FROM {spark_rel} EXCEPT ALL SELECT * FROM {duck_rel})").fetchall()[0][0]
    print(f"\n[2] Rows: DuckDB {n_duck}, Spark {n_spark} | only in DuckDB: {only_duck}, only in Spark: {only_spark}")

    # ---- 3. Storage -------------------------------------------------------
    size_csv, size_pq = object_size(RAW), object_size(SILVER_DUCK)
    print(f"[3] Size: raw CSV {size_csv:,} B, silver Parquet {size_pq:,} B")

    # ---- 4. Read speed: same question on CSV vs Parquet -------------------
    q_csv = f"""SELECT year(try_strptime(trim(date_added), '%B %d, %Y')) AS y, type, count(*)
                FROM read_csv('{RAW}', header=true, all_varchar=true) GROUP BY ALL"""
    q_pq = f"SELECT year(date_added) AS y, type, count(*) FROM {duck_rel} GROUP BY ALL"

    def time_query(q):
        out = []
        for _ in range(RUNS_READ):
            t = time.perf_counter()
            con.sql(q).fetchall()
            out.append(time.perf_counter() - t)
        return out

    read_csv_t, read_pq_t = time_query(q_csv), time_query(q_pq)
    same_answer = sorted(con.sql(q_csv + " HAVING y IS NOT NULL").fetchall()) == sorted(con.sql(q_pq).fetchall())
    print(f"[4] Query on CSV {statistics.median(read_csv_t):.3f} s, on Parquet {statistics.median(read_pq_t):.3f} s, "
          f"same answer: {same_answer}")

    # ---- Report -----------------------------------------------------------
    med = statistics.median
    md = f"""# Benchmark results

Generated by `src/07_benchmark.py` on {run_at:%Y-%m-%d %H:%M %Z}, Onyxia namespace `{NAMESPACE}`, mode: {'local files' if LOCAL else 'S3'}.
Times are wall-clock times (median of {RUNS_ENGINE} runs for engines, {RUNS_READ} runs for queries).

## 1. Silver engine: DuckDB vs PySpark (same cleaning rules)

| Engine | Runs (s) | Median (s) |
|---|---|---|
| DuckDB (`03_silver.sql`) | {', '.join(f'{t:.2f}' for t in duck_t)} | **{med(duck_t):.2f}** |
| PySpark (`03b_silver_spark.py`) | {', '.join(f'{t:.2f}' for t in spark_t)} | **{med(spark_t):.2f}** |

PySpark is {med(spark_t) / med(duck_t):.1f}x slower end to end on this 3.4 MB file (JVM and session start-up dominate).

## 2. Same output?

| | DuckDB silver | Spark silver |
|---|---|---|
| Rows | {n_duck:,} | {n_spark:,} |
| Rows only in this output | {only_duck} | {only_spark} |

{'Identical outputs: both engines apply exactly the same rules.' if only_duck == only_spark == 0 and n_duck == n_spark else 'Outputs differ: see the rows above.'}

Note: our first comparison found 1 differing row (`s6530`, title `'Consequences'` followed by a
non-breaking space U+00A0). DuckDB's `TRIM` removes non-breaking spaces, Spark's `trim()` does not.
`03b_silver_spark.py` now strips both, and the outputs match. Same SQL-like function name,
different behaviour across engines: comparing outputs row by row is what caught it.

## 3. Storage: raw CSV vs silver Parquet

| File | Size |
|---|---|
| Raw CSV (bronze) | {size_csv:,} bytes ({size_csv / 1e6:.2f} MB) |
| Silver Parquet | {size_pq:,} bytes ({size_pq / 1e6:.2f} MB) |

Parquet is {100 * (1 - size_pq / size_csv):.0f}% smaller, with typed columns (DATE, INTEGER).

## 4. Read speed: titles per year and type, DuckDB

| Source | Median (s) |
|---|---|
| Raw CSV (parse + trim at query time) | {med(read_csv_t):.3f} |
| Silver Parquet | {med(read_pq_t):.3f} |

Same answer on both sources: {same_answer}. Parquet is {med(read_csv_t) / med(read_pq_t):.1f}x faster to query.
"""
    (ROOT / "src/benchmark.md").write_text(md)
    print("\nWritten: src/benchmark.md")


if __name__ == "__main__":
    main()
