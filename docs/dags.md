# DAGs for TikTok Ads

## Purpose

- Orchestrate extract, transform and load of insights, metadata and creative for one advertiser account
- Retry transient TikTok API failures inside the DAG, never in a scheduler
- Build the mart tables with dbt at the end of each sub-DAG
- Run in production through `main.py` with a fixed `MODE`

---

## Structure

| File | Function | Role |
|---|---|---|
| `dags/dags_tiktok_ads.py` | `dags_tiktok_ads` | Run both sub-DAGs in parallel with `ThreadPoolExecutor(max_workers=2)` and wait on `future.result()` |
| `dags/_dags_campaign_insights.py` | `dags_campaign_insights` | Campaign insights → campaign metadata → dbt |
| `dags/_dags_ad_insights.py` | `dags_ad_insights` | Ad insights → ad metadata → creative → campaign metadata → dbt |

Both sub-DAGs take keyword-only arguments `access_token`, `advertiser_id`, `start_date`, `end_date`. Inside each sub-DAG the steps run sequentially.

| Step | `dags_campaign_insights` | `dags_ad_insights` |
|---|---|---|
| 1. Insights, day by day | Collect `campaign_id` | Collect `ad_id` |
| 2. Metadata | Campaign metadata for collected `campaign_id` | Ad metadata for collected `ad_id` |
| 3. Creative | – | Cover images for ads in ad metadata |
| 4. Metadata | – | Campaign metadata for `campaign_id` in ad metadata |
| 5. dbt | `dbt build --select tag:mart,tag:campaign` | `dbt build --select tag:mart,tag:ad` |

- The dbt selector with a comma is the **intersection** of tags, so each sub-DAG only builds its own mart.
- Both sub-DAGs write `campaign_metadata` on purpose, so campaign and ad data stay as close in time as possible; duplicates are removed in `stg_campaign_metadata`.
- If no ID is found for the whole date range, the sub-DAG stops early without metadata and dbt.

---

## Retry and failure policy

Wait time between attempts is `60 + (attempt - 1) * 30` seconds (60 s, then 90 s); there is no wait after the last attempt.

| Step | Attempts | Behavior |
|---|---|---|
| Insights (per day) | 3 | Retry only when the raised error has `retryable = True`; otherwise stop the sub-DAG. A day without data is skipped. A 60 s cooldown separates consecutive days |
| Metadata | 3 | Request again only `df.attrs["failed_*_ids"]`. Stop when no metadata row was retrieved at all or the token is invalid. IDs still failing after the last attempt are skipped |
| Creative | 3 | Request again only failed ads. If no row is retrieved, log a warning and continue without loading creative (the DAG does not stop) |

Results of all attempts are concatenated with `pd.concat(..., ignore_index=True)` and loaded once per entity.

---

## Production entrypoint

`main.py` runs `dags_tiktok_ads` for the date range defined by `MODE` in the `Asia/Ho_Chi_Minh` time zone.

| `MODE` | Date range |
|---|---|
| `today` | Today |
| `last3days` | 3 days ending yesterday |
| `last7days` | 7 days ending yesterday |
| `thismonth` | First day of the month to today |
| `lastmonth` | The whole previous month |

Production schedules only use `today` and `last3days`; older days are not refreshed automatically (use [backfill.md](backfill.md)).

### Environment variables

| Variable | Description |
|---|---|
| `PROJECT` | Google Cloud project of BigQuery and Secret Manager |
| `COMPANY`, `DEPARTMENT`, `ACCOUNT` | Naming parts of secrets and tables; must not contain `_` because dbt splits table names by `_` |
| `MODE` | One of the modes above |

### Secrets

| Secret | Content |
|---|---|
| `{COMPANY}_secret_{DEPARTMENT}_tiktok_account_id_{ACCOUNT}` | Advertiser ID |
| `{COMPANY}_secret_all_tiktok_token_access_user` | TikTok access token shared by all accounts |

Both are read from `projects/{PROJECT}/secrets/{secret}/versions/latest`.

### Run

The intended runtime is a Cloud Run Job (one per account) triggered by Cloud Scheduler. A local run uses Application Default Credentials and must start from the repository root.

```bash
export PROJECT="your-gcp-project"
export COMPANY="your-company"
export DEPARTMENT="your-department"
export ACCOUNT="your-account"
export MODE="today"

python main.py
```

On Windows PowerShell use `$env:PROJECT="your-gcp-project"` and so on. Any failure prints the traceback and exits with code `1`.
