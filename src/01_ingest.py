"""01_ingest.py  (Person A)
Uploads the raw Netflix CSV, unchanged, to the bronze layer of YOUR Onyxia bucket.

Usage (from the repo root, on an Onyxia VSCode service):
    uv run python src/01_ingest.py data/Netflix.zip          # Kaggle zip, unzipped automatically
    uv run python src/01_ingest.py data/netflix_titles.csv   # or the CSV directly

- Bucket = $BUCKET if set, otherwise $KUBERNETES_NAMESPACE (each Onyxia account has its own bucket)
- S3 credentials come from the AWS_* environment variables Onyxia sets in every service
- Safe to re-run: the upload overwrites the same S3 object
"""

import csv
import hashlib
import os
import sys
import zipfile
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import boto3

CSV_NAME = "netflix_titles.csv"
PREFIX = "bigdata_project/bronze/"


def s3_client():
    endpoint = os.environ["AWS_S3_ENDPOINT"]
    if not endpoint.startswith("http"):
        endpoint = "https://" + endpoint
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        aws_session_token=os.environ.get("AWS_SESSION_TOKEN"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )


def main() -> None:
    src = Path(sys.argv[1] if len(sys.argv) > 1 else f"data/{CSV_NAME}")
    namespace = os.environ.get("KUBERNETES_NAMESPACE", "<unknown>")
    bucket = os.environ.get("BUCKET", namespace)
    key = PREFIX + CSV_NAME

    print("=" * 70)
    print(f"Onyxia namespace : {namespace}")
    print(f"Run at           : {datetime.now(ZoneInfo('Europe/Paris')):%Y-%m-%d %H:%M:%S %Z}")
    print(f"Destination      : s3://{bucket}/{key}")
    print("=" * 70)

    if not src.exists():
        sys.exit(f"ERROR: {src} not found. Put the Kaggle file in data/ (it is git-ignored).")

    # Kaggle downloads come as a zip: extract the CSV next to it
    if src.suffix.lower() == ".zip":
        with zipfile.ZipFile(src) as z:
            z.extract(CSV_NAME, path=src.parent)
        print(f"Extracted {CSV_NAME} from {src}")
        src = src.parent / CSV_NAME

    data = src.read_bytes()
    with open(src, newline="", encoding="utf-8") as f:
        nb_rows = sum(1 for _ in csv.reader(f)) - 1  # minus header

    print("--- Local file")
    print(f"Path    : {src}")
    print(f"Size    : {len(data):,} bytes ({len(data) / 1_000_000:.2f} MB)")
    print(f"Rows    : {nb_rows:,} (header excluded)")
    print(f"SHA-256 : {hashlib.sha256(data).hexdigest()}")

    print("--- Upload to bronze")
    s3 = s3_client()
    s3.upload_file(str(src), bucket, key)
    print(f"Uploaded to s3://{bucket}/{key}")

    print("--- Bronze content on S3")
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=PREFIX)
    for obj in resp.get("Contents", []):
        print(f"{obj['LastModified']:%Y-%m-%d %H:%M:%S}  {obj['Size']:>12,} bytes  s3://{bucket}/{obj['Key']}")


if __name__ == "__main__":
    main()
