<p align="left">
  <img src="kidsplaza.png" alt="KidsPlaza Logo" width="300"/>
</p>

# ETL TikTok Ads

This repository extracts **TikTok Ads** performance and metadata from the TikTok Business API, loads raw data into **Google BigQuery** and builds analytics-ready mart tables with **dbt**. It supports scheduled daily synchronization and manual historical backfills.

---

## Overview

> This README documents the active **2.x** line developed on branch **`branch_2x`**.

```text
TikTok Business API v1.3
        │
        ▼
main.py (MODE) ─┐
                ├─► dags ─► extract ─► transform ─► load ─► BigQuery raw ─► dbt ─► BigQuery mart
backfill (dates)┘
```

| Layer | Location | Responsibility |
|---|---|---|
| Entrypoint | `main.py` | Resolve the date range from `MODE`, read secrets, run all DAGs |
| Backfill | `backfill/` | Same as `main.py` with an explicit `--start_date` / `--end_date` |
| DAGs | `dags/` | Orchestrate insights, metadata, creative and dbt with retries |
| ETL | `etl/` | One public function per file: `extract_*`, `transform_*`, `load_*` |
| Plugin | `plugins/google_bigquery.py` | Create datasets and tables, UPSERT DataFrames into BigQuery |
| dbt | `dbt/` | Union raw tables of all accounts and build the mart tables |

Scope:

- Daily insights at **campaign** and **ad** level
- Campaign and ad metadata, including adgroup name and optimization goal
- Cover image of the TikTok post behind each ad (Spark Ads)
- Two mart tables shared by all accounts: campaign performance and ad performance

Out of scope: advertiser and adgroup level insights, creating or editing ads on TikTok.

---

## Repository layout

```text
main.py                 Production entrypoint (MODE based)
backfill/               Manual entrypoints for a custom date range
dags/                   DAG orchestration (dags_tiktok_ads, _dags_campaign_insights, _dags_ad_insights)
etl/                    extract_*, transform_*, load_* functions
plugins/                InternalGoogleBigqueryLoader
dbt/                    dbt project (stg, int, mart) and run.py
auth/                   Reserved, intentionally empty
docs/                   Technical documentation per layer
requirements/base.in    Pinned direct dependencies
Dockerfile              Python 3.13 image, entrypoint main.py
cloudbuild.yaml         Build and push the image (version tag lives here)
```

---

## Documentation

| Document | Content |
|---|---|
| [docs/auth.md](docs/auth.md) | Google Cloud credentials, TikTok access token, IAM |
| [docs/requirements.md](docs/requirements.md) | Python version, virtual environment, dependency pinning |
| [docs/etl.md](docs/etl.md) | Extract, transform, load behavior and TikTok API usage |
| [docs/dags.md](docs/dags.md) | DAG flow, retries, runtime modes, production entrypoint |
| [docs/backfill.md](docs/backfill.md) | Manual historical reprocessing |
| [docs/plugins.md](docs/plugins.md) | BigQuery loader internals |
| [docs/dbt.md](docs/dbt.md) | dbt models, mart schema, manual runs |

---

## Branching and deployment

```text
branch_2x ─► main ─► Cloud Build (image) ─► Cloud Run Job ─► Cloud Scheduler
```

| Branch | Purpose |
|---|---|
| `main` | Production, only receives stable code from `branch_{X}x` |
| `branch_2x` | Active development of the 2.x line |

- Versions follow `X.Y.Z`: `X` architecture change, `Y` feature change, `Z` hotfix.
- The single source of the version is the image tag in `cloudbuild.yaml`; releases on `main` are tagged `vX.Y.Z`.
- `cloudbuild.yaml` only builds and pushes the image. Cloud Run Job and Cloud Scheduler are configured outside this repository: one Job per advertiser account, scheduled with `MODE=today` and `MODE=last3days`.

---

## Ownership

```text
- Internal: quang.nn@kidsplaza.vn
- External: nhatquang.nguyen.129@gmail.com
Or reach out via the internal Slack channel #data-engineering
```

Disclaimer: this project is intended for **internal use only**.
