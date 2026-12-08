"""Independent check of the gold tables.

We compute Q1, Q2 and Q3 again with pandas, directly from the raw CSV
in bronze. This check does not use DuckDB, silver or gold.
Then we compare our numbers with the gold tables.
"""
import io
import os

import boto3
import pandas as pd
import duckdb

BUCKET = os.environ.get("BUCKET", os.environ["KUBERNETES_NAMESPACE"])
PREFIX = "bigdata_project"
GOLD = f"s3://{BUCKET}/{PREFIX}/gold"


def s3_client():
    # same connection as in 01_ingest.py
    endpoint = os.environ["AWS_S3_ENDPOINT"]
    if not endpoint.startswith("http"):
        endpoint = "https://" + endpoint
    return boto3.client("s3", endpoint_url=endpoint)


def read_raw():
    # read the raw CSV from bronze, without any change
    key = f"{PREFIX}/bronze/netflix_titles.csv"
    obj = s3_client().get_object(Bucket=BUCKET, Key=key)
    return pd.read_csv(io.BytesIO(obj["Body"].read()))

def clean_dates(raw):
    # remove the 10 rows with no date, trim the spaces, keep the year
    df = raw.dropna(subset=["date_added"]).copy()
    df["date_added"] = pd.to_datetime(df["date_added"].str.strip(), format="%B %d, %Y")
    df["year_added"] = df["date_added"].dt.year
    df["lag_years"] = df["year_added"] - df["release_year"]
    return df


def compute_q1(df):
    # number of titles added per year and type
    return df.groupby(["year_added", "type"]).size().reset_index(name="nb_titles")


def compute_q2(df):
    # one row per genre, then compare 2016 and 2020
    genres = df.assign(genre=df["listed_in"].str.split(",")).explode("genre")
    genres["genre"] = genres["genre"].str.strip()
    q2 = (
        genres[genres["year_added"].isin([2016, 2020])]
        .groupby(["genre", "year_added"]).size()
        .unstack(fill_value=0)
        .reset_index()
    )
    q2.columns = ["genre_name", "nb_2016", "nb_2020"]
    q2["absolute_growth"] = q2["nb_2020"] - q2["nb_2016"]
    return q2.sort_values("absolute_growth", ascending=False)


def compute_q3(df):
    # gap between release year and year added, 2016-2020
    return (
        df[df["year_added"].between(2016, 2020)]
        .groupby(["year_added", "type"])["lag_years"]
        .agg(avg_lag_years="mean", median_lag_years="median")
        .round(2)
        .reset_index()
    )

def duckdb_conn():
    # DuckDB only reads the gold tables, the checks above use pandas
    endpoint = os.environ["AWS_S3_ENDPOINT"].replace("https://", "")
    con = duckdb.connect()
    con.execute(f"""
        CREATE SECRET gold_s3 (
            TYPE s3,
            KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
            SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}',
            SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN", "")}',
            ENDPOINT '{endpoint}',
            URL_STYLE 'path',
            REGION 'us-east-1'
        )
    """)
    return con


def read_gold(con, table):
    # return None if Elodie's table is not there yet
    try:
        return con.execute(f"SELECT * FROM read_parquet('{GOLD}/{table}.parquet')").df()
    except duckdb.Error:
        return None


def compare(name, mine, gold, keys, cols):
    if gold is None:
        print(f"\n{name}: gold table not found, skipped")
        return None
    print(f"\n{name}: pandas vs gold")
    merged = mine.merge(gold, on=keys, how="left", suffixes=("_pandas", "_gold"))
    ok = True
    for _, row in merged.iterrows():
        for col in cols:
            a, b = row[f"{col}_pandas"], row[f"{col}_gold"]
            same = pd.notna(b) and abs(float(a) - float(b)) < 0.01
            ok = ok and same
            label = " ".join(str(row[k]) for k in keys)
            print(f"  {'OK' if same else 'FAIL'} {label} | {col}: pandas={a} gold={b}")
    return ok

if __name__ == "__main__":
    raw = read_raw()
    df = clean_dates(raw)
    print("Raw rows:", len(raw), "| rows with a date:", len(df))

    q1 = compute_q1(df)
    assert q1["nb_titles"].sum() == len(df), "Q1: some titles are lost"
    q2 = compute_q2(df)
    q3 = compute_q3(df)

    # compare a few key values with the gold tables
    con = duckdb_conn()
    results = [
        compare("Q1", q1[q1["year_added"].between(2016, 2020)],
                read_gold(con, "q1_added_per_year"),
                ["year_added", "type"], ["nb_titles"]),
        compare("Q2", q2.head(3),
                read_gold(con, "q2_genre_growth"),
                ["genre_name"], ["nb_2016", "nb_2020", "absolute_growth"]),
        compare("Q3", q3[q3["year_added"] == 2019],
                read_gold(con, "q3_release_lag"),
                ["year_added", "type"], ["avg_lag_years", "median_lag_years"]),
    ]

    if False in results:
        print("\nFAIL Some values are different from gold")
        raise SystemExit(1)
    if None in results:
        print("\nWARNING Some gold tables are not there yet")
    else:
        print("\nOK All checks passed")