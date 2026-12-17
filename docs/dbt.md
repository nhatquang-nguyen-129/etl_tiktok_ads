# dbt for TikTok Ads

## Purpose

- Build analytics-ready mart tables in Google BigQuery from the raw tables written by the ETL
- Use dbt only for SQL transformations; extraction and loading happen upstream in Python
- Combine raw tables of **all accounts** of the company into shared mart tables
- Join insights with metadata and creative, and define the final grain of each mart

---

## Project

| File | Content |
|---|---|
| `dbt/dbt_project.yml` | Project `pipeline_tiktok_ads`; `stg` and `int` are `ephemeral`, `mart` is `table` with tag `mart`; vars `company`, `department`, `account` read from env |
| `dbt/profiles.yml` | BigQuery target with `method: oauth` (Application Default Credentials), dataset `{COMPANY}_dataset_tiktok_api_mart`, location `asia-southeast1`, 2 threads. The GCP project is fixed in this file on purpose and does not read `PROJECT` |
| `dbt/run.py` | `dbt_tiktok_ads(google_cloud_project=..., select=...)` runs `dbt build --profiles-dir . --select <select> --no-write-json` in the `dbt/` folder and streams the output |

- The folder `dbt/` shadows the `dbt` Python package: call dbt only through the CLI, never `import dbt` in Python.
- dbt creates the mart dataset if it does not exist.

---

## Models

```text
stg (ephemeral) ─► int (ephemeral) ─► mart (table)
```

### Staging

Each staging model lists matching raw tables through `INFORMATION_SCHEMA.TABLES` of `{COMPANY}_dataset_tiktok_api_raw` and unions them. `department` and `account` are parsed from the table name (`split(table_name, '_')` positions 3 and 4). When no table exists, the model returns an empty typed result.

| Model | Raw tables | Notes |
|---|---|---|
| `stg_campaign_insights` | `%_campaign_m______` | `date` cast to `DATE`; `spend` cast to `FLOAT64`; 4 purchase and messaging metrics cast to `INT64`; `objective_type` |
| `stg_ad_insights` | `%_ad_m______` | Same as campaign |
| `stg_campaign_metadata` | `%_campaign_metadata` | One row per `department`, `account`, `advertiser_id`, `campaign_id` via `qualify row_number()` (both sub-DAGs write this table) |
| `stg_ad_metadata` | `%_ad_metadata` | One row per `department`, `account`, `advertiser_id`, `ad_id` via `qualify row_number()` |
| `stg_ad_creative` | `%_ad_creative` | `video_cover_url` per ad |

### Intermediate

| Model | Joins |
|---|---|
| `int_campaign_insights` | `stg_campaign_insights` left join `stg_campaign_metadata` on `department`, `account`, `advertiser_id`, `campaign_id` |
| `int_ad_insights` | `stg_ad_insights` left join `stg_ad_metadata` (on `ad_id`), `stg_campaign_metadata` (on `campaign_id` of ad metadata) and `stg_ad_creative` (on `ad_id`), all scoped by `department`, `account`, `advertiser_id` |

Business rules applied in `int_*`:

- **Status:** `operation_status` is mapped to 🟢 `ENABLE` / `AUDIT`, ⚪ `DISABLE` / `PAUSED`, 🔴 `REJECT` / `DELETE` / `INVALID` / `FROZEN`, ❓ anything else or missing metadata.
- **Result type:** rows whose insights `objective_type` is `REACH` get `result_type = IMPRESSIONS`, because the transform already stored `impressions` as their `result`. Other rows get `result_type = optimization_goal` from metadata. `optimization_goal` keeps the original value.

### Mart

Both marts are rebuilt in full on every run, partitioned by `date` and contain every account of the company.

| | Campaign | Ad |
|---|---|---|
| Table | `{COMPANY}_table_tiktok_all_all_campaign_performance` | `{COMPANY}_table_tiktok_all_all_ad_performance` |
| Model | `mart_campaign_insights` | `mart_ad_insights` |
| Grain | day × campaign | day × ad |
| Cluster | `advertiser_id`, `campaign_id` | `advertiser_id`, `ad_id` |
| Time | `date`, `month` (`YYYY-MM`), `year` | Same |
| Identity | `department`, `account`, `advertiser_id`, `campaign_id`, `campaign_name`, `campaign_status` | `department`, `account`, `advertiser_id`, `campaign_id`, `adgroup_id`, `ad_id`, `ad_name`, `ad_status`, `video_id`, `video_cover_url` |
| Metrics | `impressions`, `clicks`, `spend`, `currency`, `result`, `result_type`, `optimization_goal`, `engaged_view_15s`, `purchase`, `onsite_total_purchase`, `onsite_shopping`, `offline_shopping_events`, `messaging_total_conversation_tiktok_direct_message` | Same, plus `optimization_event` |
| From campaign name | `platform`, `objective`, `budget_group`, `region`, `category_level_1`, `optimization`, `track`, `pillar`, `group` | Same |
| From adgroup name | – | `adgroup_name`, `location`, `gender`, `age`, `audience`, `format`, `strategy`, `angle`, `content`, `type` |

Reading rules:

- Do not add `result` across different `result_type` values.
- Do not add `spend` across different `currency` values.
- Campaign and ad marts carry the same spend at two levels; never add them together.
- `video_cover_url` expires about 24 hours after extraction.
- `complete_payment` is stored in raw tables only.

---

## Run manually

Run from the repository root with Application Default Credentials.

```bash
export COMPANY="your-company"
export DEPARTMENT="your-department"
export ACCOUNT="your-account"

# Parse and compile without querying data
dbt parse --project-dir dbt --profiles-dir dbt

# Build one mart (same selectors as the DAGs)
dbt build --project-dir dbt --profiles-dir dbt --select tag:mart,tag:campaign
dbt build --project-dir dbt --profiles-dir dbt --select tag:mart,tag:ad
```

On Windows PowerShell set variables with `$env:COMPANY="your-company"` and continue lines with a backtick. Installing dbt is covered in [requirements.md](requirements.md) (`dbt-core` and `dbt-bigquery` are pinned in `requirements/base.in`).
