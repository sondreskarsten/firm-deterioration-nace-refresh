# firm-deterioration-nace-refresh

Quarterly Cloud Run Job that recomputes the 2-digit NACE → P(konkurs within 18mo)
target encoding for the firm-deterioration Model E.

## Why

Per `cross-pipeline/firm-deterioration.md` gotcha #19: per-snapshot AUC drifts
**0.915 → 0.859 over 18 months** without refresh. There was previously NO
scheduled job for NACE re-estimation; this fills that gap.

## What it does

For each run:

1. Locates the latest enheter snapshot at `gs://sondre_brreg_data/enheter/parsed/v1/state/{date}.parquet`
2. Reads `gs://sondre_brreg_data/raw/konkurs_dataset/konkurs_master.parquet`
3. For each orgnr in enheter with non-null `nace_1`, joins to konkurs outcomes
   where `konkurs_year ≤ snapshot_date + 18mo`
4. Aggregates to 2-digit NACE: `nace_rates = AVG(konkurs_18mo) GROUP BY SUBSTR(nace_1, 1, 2)`
5. Writes:
   - `gs://firm-deterioration/data/nace_rates_{YYYY-Q[1-4]}.parquet` (historical archive)
   - `gs://firm-deterioration/data/nace_rates_latest.parquet` (stable pointer)

Schema: `(nace_2digit, base_rate, n_obs, computed_at, snapshot_date, outcome_cutoff_date)`.

## Mirrors enrich.R lines 24-29

```R
nace_rates <- tapply(train$konkurs_18mo, substr(train$naeringskode1, 1, 2), mean)
```

## Production cut-over

Currently the R production scoring code bundles `nace_rates` inside
`optb_model_e.rds`. To consume this refresh output, R production code needs:

```R
nace_rates_df <- arrow::read_parquet("gs://firm-deterioration/data/nace_rates_latest.parquet")
nace_rates <- setNames(nace_rates_df$base_rate, nace_rates_df$nace_2digit)
```

That R-side wiring is **NOT in scope for this job** — it writes the parquet
and lets the senior decide on production cut-over.

## Schedule

`0 8 1 1,4,7,10 *` (8 AM Oslo, first day of each quarter — Jan/Apr/Jul/Oct 1st).

Cloud Run Job: `europe-north1`. Cloud Scheduler: `europe-west1`.

## Deploy

```bash
./deploy.sh
```

Bucket `gs://firm-deterioration/`, service account `s1sfreracct@sondreskarsten-d7d14.iam.gserviceaccount.com`.
