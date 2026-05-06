"""Quarterly NACE base-rate refresh for firm-deterioration Model E.

Recomputes the 2-digit NACE → P(konkurs within 18mo) target encoding from the
most recent enheter snapshot + konkurs_master outcomes. Writes a quarterly
parquet to gs://firm-deterioration/data/nace_rates_{YYYY-Q[1-4]}.parquet
plus a stable nace_rates_latest.parquet pointer.

Per firm-deterioration gotcha #19 (cross-pipeline/firm-deterioration.md):
per-snapshot AUC drifts 0.915 → 0.859 over 18 months without refresh.

The refresh logic mirrors enrich.R lines 24-29 exactly:
    nace_rates <- tapply(train$konkurs_18mo, substr(train$naeringskode1, 1, 2), mean)

Training window is the most recent 18 months PRIOR to today minus 18 months
(so that konkurs outcomes are fully observable in the [snapshot, snapshot+18mo]
forward window). For 2026-05 refresh: snapshot population from latest enheter,
outcomes from konkurs_master where year ≤ snapshot_date + 18mo.

The R production scoring code currently bundles nace_rates inside
optb_model_e.rds. To consume this refresh output, the R code needs to:
    nace_rates_df <- arrow::read_parquet("gs://.../nace_rates_latest.parquet")
    nace_rates <- setNames(nace_rates_df$base_rate, nace_rates_df$nace_2digit)
That R-side wiring is NOT in scope for this job — this job only writes the
parquet and lets the senior decide on production cut-over.
"""
import datetime
import hashlib
import os
import tempfile
import time
import uuid

import duckdb
from google.cloud import storage

PROJECT = "sondreskarsten-d7d14"
INPUT_BUCKET = "sondre_brreg_data"
OUTPUT_BUCKET = "firm-deterioration"
ENHETER_PREFIX = "enheter/parsed/v1/state/"
KONKURS_PATH = "raw/konkurs_dataset/konkurs_master.parquet"
OUTPUT_PREFIX = "data/nace_rates"


def get_gcs_client():
    key_path = os.environ.get(
        "GOOGLE_APPLICATION_CREDENTIALS",
        "/mnt/project/sondreskarsten-d7d14-8486be2d085b.json",
    )
    if os.path.exists(key_path):
        return storage.Client.from_service_account_json(key_path)
    return storage.Client(project=PROJECT)


def find_latest_enheter_snapshot(client) -> str:
    bucket = client.bucket(INPUT_BUCKET)
    latest = None
    latest_date = ""
    for blob in bucket.list_blobs(prefix=ENHETER_PREFIX):
        if not blob.name.endswith(".parquet"):
            continue
        fname = blob.name.rsplit("/", 1)[-1]
        date_part = fname.replace(".parquet", "")
        if len(date_part) != 10 or date_part[4] != "-" or date_part[7] != "-":
            continue
        if date_part > latest_date:
            latest_date = date_part
            latest = blob.name
    if latest is None:
        raise RuntimeError(f"no enheter snapshot found under {ENHETER_PREFIX}")
    print(f"  latest enheter snapshot: {latest_date}", flush=True)
    return latest, latest_date


def quarter_label(d: datetime.date) -> str:
    q = (d.month - 1) // 3 + 1
    return f"{d.year}-Q{q}"


def run():
    t0 = time.monotonic()
    run_id = str(uuid.uuid4())
    today = datetime.date.today()
    run_label = quarter_label(today)
    print(f"nace-refresh | run_id={run_id} | today={today} | label={run_label}",
          flush=True)

    client = get_gcs_client()
    in_bucket = client.bucket(INPUT_BUCKET)
    out_bucket = client.bucket(OUTPUT_BUCKET)

    print("1. locating latest enheter snapshot...", flush=True)
    enheter_blob_name, snapshot_date_str = find_latest_enheter_snapshot(client)
    snapshot_date = datetime.date.fromisoformat(snapshot_date_str)
    cutoff_date = snapshot_date + datetime.timedelta(days=18 * 30)
    print(f"  snapshot_date    : {snapshot_date}", flush=True)
    print(f"  outcome_cutoff   : {cutoff_date} (snapshot + 18mo)", flush=True)
    print(f"  outcome_year_max : {cutoff_date.year}", flush=True)

    print("2. downloading inputs...", flush=True)
    tmpdir = tempfile.mkdtemp(prefix="nace_")
    enh_local = os.path.join(tmpdir, "enheter.parquet")
    in_bucket.blob(enheter_blob_name).download_to_filename(enh_local)
    enh_size = os.path.getsize(enh_local)
    print(f"  enheter        : {enh_size/1e6:.0f} MB", flush=True)

    km_local = os.path.join(tmpdir, "konkurs_master.parquet")
    in_bucket.blob(KONKURS_PATH).download_to_filename(km_local)
    km_size = os.path.getsize(km_local)
    print(f"  konkurs_master : {km_size/1e6:.0f} MB", flush=True)

    print("3. computing NACE rates...", flush=True)
    con = duckdb.connect()
    con.execute("PRAGMA memory_limit='8GB'")
    con.execute("SET threads=4")

    con.execute(f"""
        CREATE OR REPLACE TABLE enh AS
        SELECT org_nr AS orgnr,
               nace_1 AS naeringskode1,
               SUBSTR(nace_1, 1, 2) AS nace_2digit
        FROM read_parquet('{enh_local}')
        WHERE org_nr IS NOT NULL
          AND LENGTH(org_nr) = 9
    """)
    n_enh = con.sql("SELECT COUNT(*) FROM enh").fetchone()[0]
    n_with_nace = con.sql("SELECT COUNT(*) FROM enh WHERE nace_2digit IS NOT NULL").fetchone()[0]
    print(f"  enheter with valid orgnr        : {n_enh:,}", flush=True)
    print(f"  enheter with non-null nace_1    : {n_with_nace:,} ({n_with_nace/n_enh:.1%})",
          flush=True)

    con.execute(f"""
        CREATE OR REPLACE TABLE km AS
        SELECT orgnr, year AS konkurs_year
        FROM read_parquet('{km_local}')
        WHERE orgnr IS NOT NULL
          AND LENGTH(orgnr) = 9
          AND year IS NOT NULL
          AND year <= {cutoff_date.year}
    """)
    n_km = con.sql("SELECT COUNT(*) FROM km").fetchone()[0]
    print(f"  konkurs events ≤ year {cutoff_date.year}: {n_km:,}", flush=True)

    con.execute(f"""
        CREATE OR REPLACE TABLE labelled AS
        SELECT e.orgnr,
               e.nace_2digit,
               CASE WHEN k.konkurs_year IS NOT NULL
                    AND k.konkurs_year <= {cutoff_date.year}
                    THEN 1 ELSE 0 END AS konkurs_18mo
        FROM enh e
        LEFT JOIN km k ON k.orgnr = e.orgnr
        WHERE e.nace_2digit IS NOT NULL
    """)

    con.execute(f"""
        CREATE OR REPLACE TABLE nace_rates AS
        SELECT nace_2digit,
               AVG(konkurs_18mo)::DOUBLE AS base_rate,
               COUNT(*) AS n_obs,
               TIMESTAMP '{datetime.datetime.utcnow().isoformat()}' AS computed_at,
               DATE '{snapshot_date}' AS snapshot_date,
               DATE '{cutoff_date}' AS outcome_cutoff_date
        FROM labelled
        GROUP BY nace_2digit
        ORDER BY nace_2digit
    """)
    n_classes = con.sql("SELECT COUNT(*) FROM nace_rates").fetchone()[0]
    global_rate = con.sql("SELECT AVG(konkurs_18mo) FROM labelled").fetchone()[0]
    print(f"  nace_rates rows  : {n_classes}", flush=True)
    print(f"  global base rate : {global_rate:.4%}", flush=True)

    print("4. writing outputs...", flush=True)
    out_local = os.path.join(tmpdir, "nace_rates.parquet")
    con.execute(f"COPY nace_rates TO '{out_local}' (FORMAT PARQUET)")
    sz = os.path.getsize(out_local)

    quarterly = f"{OUTPUT_PREFIX}_{run_label}.parquet"
    latest = f"{OUTPUT_PREFIX}_latest.parquet"
    out_bucket.blob(quarterly).upload_from_filename(out_local,
        content_type="application/octet-stream")
    out_bucket.blob(latest).upload_from_filename(out_local,
        content_type="application/octet-stream")
    print(f"  wrote gs://{OUTPUT_BUCKET}/{quarterly} ({sz:,} B)", flush=True)
    print(f"  wrote gs://{OUTPUT_BUCKET}/{latest} ({sz:,} B)", flush=True)

    df = con.sql("SELECT nace_2digit, base_rate, n_obs FROM nace_rates ORDER BY base_rate DESC LIMIT 5").df()
    print(f"\n  top-5 highest base rate:")
    for _, row in df.iterrows():
        print(f"    {row['nace_2digit']:>4s}  rate={row['base_rate']:.4%}  n={int(row['n_obs']):>7,}",
              flush=True)
    df = con.sql("SELECT nace_2digit, base_rate, n_obs FROM nace_rates ORDER BY base_rate ASC LIMIT 5").df()
    print(f"\n  bottom-5 lowest base rate:")
    for _, row in df.iterrows():
        print(f"    {row['nace_2digit']:>4s}  rate={row['base_rate']:.4%}  n={int(row['n_obs']):>7,}",
              flush=True)

    print(f"\ndone in {time.monotonic()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    run()
