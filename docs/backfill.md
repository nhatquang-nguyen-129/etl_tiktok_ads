# Backfill for TikTok Ads

## Purpose

- Reprocess historical data for an explicit date range instead of a `MODE`
- Run one or both sub-DAGs with the same extract, load and dbt logic as production
- Intended for controlled runs from a local environment

---

## Entrypoints

| Module | Runs |
|---|---|
| `backfill.backfill_tiktok_ads` | Both sub-DAGs in parallel (`dags_tiktok_ads`) |
| `backfill.backfill_campaign_insights` | Campaign sub-DAG only |
| `backfill.backfill_ad_insights` | Ad sub-DAG only |

- Arguments `--start_date` and `--end_date` are required, in `YYYY-MM-DD` format, with `start_date <= end_date`.
- Environment variables `PROJECT`, `COMPANY`, `DEPARTMENT`, `ACCOUNT` are required; `MODE` is not used.
- Secrets are read from Secret Manager exactly as in `main.py` (see [dags.md](dags.md)).
- Run from the repository root with `python -m` so that imports and the `dbt/` working directory resolve.

---

## Run

### macOS

```bash
export PROJECT="your-gcp-project"
export COMPANY="your-company"
export DEPARTMENT="your-department"
export ACCOUNT="your-account"

python -m backfill.backfill_tiktok_ads --start_date=2026-01-01 --end_date=2026-01-31
python -m backfill.backfill_campaign_insights --start_date=2026-01-01 --end_date=2026-01-31
python -m backfill.backfill_ad_insights --start_date=2026-01-01 --end_date=2026-01-31
```

### Windows PowerShell

```bash
$env:PROJECT="your-gcp-project"
$env:COMPANY="your-company"
$env:DEPARTMENT="your-department"
$env:ACCOUNT="your-account"

python -m backfill.backfill_tiktok_ads --start_date=2026-01-01 --end_date=2026-01-31
```

---

## Notes

- Insights are requested one day at a time with a 60 s cooldown between days, so a 30-day range takes at least 30 minutes.
- Metadata and creative are refreshed only for campaigns and ads that have insights in the range.
- `video_cover_url` expires about 24 hours after extraction; covers of ads backfilled for old dates will not stay viewable.
- After a schema change (new or renamed columns), drop the affected raw tables or the raw and mart datasets before the backfill. The loader recreates datasets and tables, and dbt recreates the mart dataset.
