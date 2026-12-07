"""Run a DuckDB .sql file against Onyxia S3 and print every result.

Usage (from the repo root, on an Onyxia VSCode service):
    uv run python src/run_sql.py src/02_quality_report.sql

What it does:
- prints the Onyxia namespace and the current date/time (needed on every screenshot)
- connects DuckDB to Onyxia S3 using the AWS_* environment variables Onyxia provides
- replaces ${BUCKET} and ${RAW_PATH} in the SQL file
- runs each statement and prints its result; a comment line starting with
  "-- ##" just before a statement is printed as its title

Environment variables:
- BUCKET    defaults to $KUBERNETES_NAMESPACE (each Onyxia account has its own bucket)
- RAW_PATH  defaults to s3://$BUCKET/bigdata_project/bronze/netflix_titles.csv
            (set it to a local path to test without S3, e.g. RAW_PATH=data/netflix_titles.csv)
"""

import os
import sys
import time
from datetime import datetime

import duckdb


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    endpoint = os.environ.get("AWS_S3_ENDPOINT")
    if endpoint:
        endpoint = endpoint.replace("https://", "").replace("http://", "")
        con.execute("INSTALL httpfs; LOAD httpfs;")
        env = os.environ.get
        con.execute(
            f"""
            CREATE OR REPLACE SECRET onyxia_s3 (
                TYPE s3,
                KEY_ID '{env("AWS_ACCESS_KEY_ID", "")}',
                SECRET '{env("AWS_SECRET_ACCESS_KEY", "")}',
                SESSION_TOKEN '{env("AWS_SESSION_TOKEN", "")}',
                ENDPOINT '{endpoint}',
                REGION '{env("AWS_DEFAULT_REGION", "us-east-1")}',
                URL_STYLE 'path',
                USE_SSL true
            )
            """
        )
    return con


def split_statements(sql: str):
    """Yield (title, statement) pairs. Titles come from '-- ##' comment lines."""
    title, buf = None, []
    for line in sql.splitlines():
        stripped = line.strip()
        if stripped.startswith("-- ##"):
            title = stripped[5:].strip()
            continue
        if stripped.startswith("--") or not stripped:
            continue
        buf.append(line)
        if stripped.endswith(";"):
            yield title, "\n".join(buf)
            title, buf = None, []
    if buf:
        yield title, "\n".join(buf)


def main() -> None:
    if len(sys.argv) != 2:
        sys.exit("usage: python src/run_sql.py <file.sql>")

    namespace = os.environ.get("KUBERNETES_NAMESPACE", "<no-namespace>")
    bucket = os.environ.get("BUCKET", namespace)
    raw_path = os.environ.get(
        "RAW_PATH", f"s3://{bucket}/bigdata_project/bronze/netflix_titles.csv"
    )

    print("=" * 70)
    print(f"Onyxia namespace : {namespace}")
    print(f"Run at           : {datetime.now():%Y-%m-%d %H:%M:%S}")
    print(f"SQL file         : {sys.argv[1]}")
    print(f"Raw data         : {raw_path}")
    print(f"DuckDB version   : {duckdb.__version__}")
    print("=" * 70)

    with open(sys.argv[1], encoding="utf-8") as f:
        sql = f.read().replace("${BUCKET}", bucket).replace("${RAW_PATH}", raw_path)

    con = connect()
    start = time.perf_counter()
    for title, stmt in split_statements(sql):
        if title:
            print(f"\n## {title}")
        rel = con.sql(stmt)
        is_ddl = stmt.lstrip().upper().startswith(("CREATE", "INSTALL", "LOAD", "SET", "COPY", "DROP"))
        if rel is not None and not is_ddl:
            rel.show(max_rows=50, max_width=200)
    print(f"\nDone in {time.perf_counter() - start:.2f} s")


if __name__ == "__main__":
    main()
