import os
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

LOCAL = "--local" in sys.argv
NAMESPACE = os.environ.get("KUBERNETES_NAMESPACE", "<unknown>")
BUCKET = os.environ.get("BUCKET", NAMESPACE)

if LOCAL:
    RAW_PATH = "data/netflix_titles.csv"
    OUT_PATH = "data/silver_spark"
else:
    RAW_PATH = f"s3a://{BUCKET}/bigdata_project/bronze/netflix_titles.csv"
    OUT_PATH = f"s3a://{BUCKET}/bigdata_project/silver_spark"

COLUMNS = ["show_id", "type", "title", "director", "cast", "country", "date_added",
           "release_year", "rating", "duration", "listed_in", "description"]


def build_spark() -> SparkSession:
    b = (SparkSession.builder
         .appName("netflix-silver-spark")
         .master(os.environ.get("SPARK_MASTER", "local[*]"))
         .config("spark.sql.ansi.enabled", "false")       # invalid date -> NULL, like TRY_STRPTIME
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false"))

    if not LOCAL:
        endpoint = os.environ["AWS_S3_ENDPOINT"]
        if not endpoint.startswith("http"):
            endpoint = "https://" + endpoint
        b = (b.config("spark.hadoop.fs.s3a.endpoint", endpoint)
              .config("spark.hadoop.fs.s3a.path.style.access", "true")
              .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
              .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"]))
        if os.environ.get("AWS_SESSION_TOKEN"):
            b = (b.config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
                  .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                          "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"))
        # pip-installed PySpark has no S3 connector: download it (Onyxia Spark images already have it)
        if not os.environ.get("SPARK_HOME"):
            b = b.config("spark.jars.packages",
                         os.environ.get("SPARK_S3_PACKAGES", "org.apache.hadoop:hadoop-aws:3.4.1"))
    return b.getOrCreate()


def clean(c: str):
    """trim + empty string -> NULL (same as the DuckDB macro clean()).
    DuckDB's TRIM also removes non-breaking spaces (U+00A0) but Spark's trim() does not:
    found with 07_benchmark.py on title s6530 'Consequences\\xa0', so we strip both here."""
    trimmed = F.regexp_replace(F.col(c), "^[  ]+|[  ]+$", "")
    return F.when(trimmed == "", None).otherwise(trimmed)


def main() -> None:
    print("=" * 70)
    print(f"Onyxia namespace : {NAMESPACE}")
    print(f"Run at           : {datetime.now(ZoneInfo('Europe/Paris')):%Y-%m-%d %H:%M:%S %Z}")
    print(f"Input            : {RAW_PATH}")
    print(f"Output           : {OUT_PATH}")
    print("=" * 70)

    t0 = time.perf_counter()
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    t_session = time.perf_counter() - t0
    print(f"Spark {spark.version} session ready in {t_session:.2f} s")

    t1 = time.perf_counter()

    # 1. Read everything as text (multiLine: some descriptions contain line breaks)
    raw = (spark.read
           .option("header", "true")
           .option("multiLine", "true")
           .option("quote", '"')
           .option("escape", '"')
           .option("inferSchema", "false")
           .csv(RAW_PATH))

    is_duration = F.coalesce(clean("rating").rlike(r"^\d+ min$"), F.lit(False))

    # 2-3. trim, parse date, move duration found in rating
    staged = raw.select(
        clean("show_id").alias("show_id"),
        clean("type").alias("type"),
        clean("title").alias("title"),
        clean("director").alias("director"),
        clean("cast").alias("cast"),
        clean("country").alias("country"),
        F.to_date(clean("date_added"), "MMMM d, yyyy").alias("date_added"),
        clean("release_year").cast("int").alias("release_year"),
        F.when(is_duration, None).otherwise(clean("rating")).alias("rating"),
        F.when(is_duration & clean("duration").isNull(), clean("rating"))
         .otherwise(clean("duration")).alias("duration"),
        clean("listed_in").alias("listed_in"),
        clean("description").alias("description"),
    ).cache()

    # 4. one row per show_id
    w = Window.partitionBy("show_id").orderBy(F.col("date_added").asc_nulls_last())
    dedup = staged.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn").cache()

    # 5-6. split duration, drop rows without a date
    silver = (dedup
              .withColumn("duration_min",
                          F.when(F.col("duration").like("% min"),
                                 F.regexp_extract("duration", r"(\d+)", 1).cast("int")))
              .withColumn("nb_seasons",
                          F.when(F.col("duration").like("%Season%"),
                                 F.regexp_extract("duration", r"(\d+)", 1).cast("int")))
              .filter(F.col("date_added").isNotNull())
              .select("show_id", "type", "title", "director", "cast", "country", "date_added",
                      "release_year", "rating", "duration_min", "nb_seasons", "listed_in",
                      "description"))

    silver.coalesce(1).write.mode("overwrite").parquet(OUT_PATH)
    t_process = time.perf_counter() - t1

    # Audit: must give the same numbers as the DuckDB silver audit
    n_raw, n_staged, n_dedup = raw.count(), staged.count(), dedup.count()
    n_silver = spark.read.parquet(OUT_PATH).count()
    audit = [
        ("rows_raw", n_raw),
        ("date_added_empty", raw.filter(clean("date_added").isNull()).count()),
        ("date_added_with_extra_spaces",
         raw.filter(F.col("date_added").isNotNull() & (F.col("date_added") != F.trim("date_added"))).count()),
        ("rating_contained_a_duration", raw.filter(clean("rating").rlike(r"^\d+ min$")).count()),
        ("duplicate_show_id_removed", n_staged - n_dedup),
        ("rows_dropped_no_date", n_dedup - n_silver),
        ("rows_silver", n_silver),
    ]
    print("\n## Silver audit (Spark)")
    for name, n in audit:
        print(f"  {name:<32} {n:>6}")

    print(f"\nSpark session start : {t_session:.2f} s")
    print(f"Spark processing    : {t_process:.2f} s   (read CSV -> clean -> write Parquet)")
    print(f"Total               : {time.perf_counter() - t0:.2f} s")
    spark.stop()


if __name__ == "__main__":
    main()
