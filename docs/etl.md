# ETL for TikTok Ads

## Purpose

- **Extract** insights and metadata from the TikTok Business API `v1.3` with `requests`
- **Transform** API records into typed, flat DataFrames
- **Load** DataFrames into Google BigQuery raw tables with an idempotent **UPSERT**

Each file in `etl/` exposes exactly one public function named after the file. There are no shared helpers: every extract function builds its own headers and handles its own errors.

| Entity | Extract | Transform | Load |
|---|---|---|---|
| Campaign insights | `extract_campaign_insights` | `transform_campaign_insights` | `load_campaign_insights` |
| Ad insights | `extract_ad_insights` | `transform_ad_insights` | `load_ad_insights` |
| Campaign metadata | `extract_campaign_metadata` | `transform_campaign_metadata` | `load_campaign_metadata` |
| Ad metadata | `extract_ad_metadata` | `transform_ad_metadata` | `load_ad_metadata` |
| Ad creative | `extract_ad_creative` | – | `load_ad_creative` |

---

## Extract

### Request conventions

- Base URL `https://business-api.tiktok.com/open_api/v1.3/`, every endpoint uses `GET`.
- Header `Access-Token` carries the token; timeout is `(30, 600)` seconds (connect, read).
- `report`, `advertiser`, `campaign`, `adgroup` and `ad` endpoints receive parameters as a **JSON body** (`requests.get(..., json=payload)`).
- `identity/get/`, `identity/video/info/`, `identity/video/get/` and `smart_plus/ad/get/` only read the **query string** (`params=`); a JSON body returns `40002 advertiser_id: value is required`. JSON-typed query parameters such as `filtering` are JSON-encoded strings.

### Endpoints

| Endpoint | Used by | Call pattern | Fields used |
|---|---|---|---|
| `report/integrated/get/` | Campaign and ad insights | One call per day, `report_type=BASIC`, `page_size=1000` | See Insights |
| `advertiser/info/` | Both metadata extracts | Once per metadata attempt | `name` → `advertiser_name`, `currency` |
| `campaign/get/` | Campaign metadata | One call per `campaign_id` | `campaign_id`, `campaign_name`, `campaign_type`, `operation_status`, `objective_type` |
| `adgroup/get/` | Campaign metadata | Batches of 100 `campaign_ids`, paginated | `campaign_id`, `optimization_goal` |
| `ad/get/` | Ad metadata | One call per `ad_id` | `ad_id`, `ad_name`, `adgroup_id`, `adgroup_name`, `campaign_id`, `campaign_name`, `operation_status`, `create_time`, `ad_format`, `optimization_event`, `video_id`, `identity_type`, `identity_id`, `tiktok_item_id`, `smart_plus_ad_id` |
| `adgroup/get/` | Ad metadata | Batches of 100 `adgroup_ids` | `adgroup_id`, `optimization_goal` |
| `smart_plus/ad/get/` | Ad metadata | Batches of 100 `smart_plus_ad_ids`, query string | `ad_name` of Smart+ ads |
| `identity/get/` | Ad creative | Once per creative attempt, query string | `identity_id`, `identity_authorized_bc_id` |
| `identity/video/info/` | Ad creative | One call per distinct TikTok post, query string | `video_detail.video_info.poster_url` |
| `identity/video/get/` | Ad creative fallback | Only for posts where `identity/video/info/` returns `40000` (expired Spark Ads authorization). One listing per identity, query string, paginated by `cursor` / `has_more` (about 19 posts per page), at most 30 pages, stops once all posts are found | `video_list[].item_id`, `video_list[].video_info.poster_url` |

### Insights

- `data_level` is `AUCTION_CAMPAIGN` or `AUCTION_AD`; dimensions are `campaign_id` or `ad_id` plus `stat_time_day`; `start_date` equals `end_date`.
- Metrics: `result`, `spend`, `impressions`, `clicks`, `engaged_view_15s`, `purchase`, `complete_payment`, `onsite_total_purchase`, `offline_shopping_events`, `onsite_shopping`, `messaging_total_conversation_tiktok_direct_message`, plus the attribute `objective_type` (campaign objective on every row). The report does not accept `optimization_goal`.
- Pagination increments `page` until `data.page_info.total_page`, stops early on an empty page and, when `page_info` is missing, stops on a page shorter than `page_size`.
- Each `data.list[]` item is flattened from `dimensions` and `metrics` into one row, with `advertiser_id` added.
- **Campaign `result`:** the `AUCTION_CAMPAIGN` report always returns `result = 0`. `extract_campaign_insights` therefore requests an `AUCTION_ADGROUP` report for the same day (dimensions `adgroup_id`, `stat_time_day`; metrics `result`, `campaign_id`), sums `result` per campaign and day and overwrites the campaign `result`. The sum matches the sum of ad-level `result`.

### Metadata

- Metadata is requested only for IDs that appeared in insights of the run's date range.
- **Campaign:** `objective_type` is the campaign objective (the legacy `objective` field always returns `LANDING_PAGE`). `optimization_goal` is the goal shared by all adgroups of the campaign; a campaign whose adgroups have different goals gets an empty goal with a warning.
- **Ad:** `optimization_goal` comes from the adgroup. For Upgraded Smart+ ads (`smart_plus_ad_id` present) `ad/get/` returns a generated name (post caption + `_` + Smart+ ad name), so `ad_name` is taken from `smart_plus/ad/get/`, which is the name shown in Ads Manager. Other ads keep the `ad/get/` name. `smart_plus_ad_id` is used internally and not returned.
- `ad_id` in insights and metadata is the creative ID; for Smart+ ads Ads Manager shows `smart_plus_ad_id` instead (currently one creative per Smart+ ad).

### Creative

- Ads are Spark Ads (TikTok posts, `identity_type` `AUTH_CODE` or `BC_AUTH_TT`) with an empty `video_id`, so the cover image is read from the post, not from the video library.
- Input is the list of ads from ad metadata (`ad_id`, `identity_type`, `identity_id`, `tiktok_item_id`). Ads without a TikTok post are skipped with a warning.
- `BC_AUTH_TT` posts require `identity_authorized_bc_id`, resolved from `identity/get/`.
- Each distinct post is requested once; output rows are `advertiser_id`, `ad_id`, `tiktok_item_id`, `video_cover_url`.
- `video_cover_url` is a signed TikTok link that expires about 24 hours after extraction (`x-expires`).

### Error handling

TikTok can return HTTP 200 with an error in the JSON `code` field; every `code != 0` is an error. Each call has a `try` block limited to `requests.get`, `raise_for_status()`, `resp.json()` and a JSON object check, followed by the `code` check outside the `try`.

| Group | Condition | Behavior |
|---|---|---|
| Expired or invalid token | `code` `40100`, `40101` | Raise with `retryable = False` |
| Retryable | `code` `40102`, `50000`, `50001`; HTTP ≥ 500 or 429; `Timeout`, `ConnectionError`, `ChunkedEncodingError`, `JSONDecodeError` (HTML error page or non-object JSON) | Insights: raise with `retryable = True`. Metadata and creative: return the IDs in `df.attrs` for the next attempt |
| Non-retryable | Any other `code`, HTTP 4xx except 429, unknown errors | Insights: raise with `retryable = False`. Metadata and creative: skip the ID or batch with a warning |

Metadata and creative extracts never raise for a single ID. They always return a DataFrame with the full column set and:

- `df.attrs["failed_*_ids"]`: IDs to request again (transient failures only)
- `df.attrs["retryable"]`: `True` when that list is not empty

The per-ID loop defers all remaining IDs after an HTTP 429 or after 3 transient failures (`EXTRACT_FAILED_LIMIT = 3`). A transient failure of `advertiser/info/` defers every ID. A transient failure of a batch call (`adgroup/get/`, `smart_plus/ad/get/`) defers the rows of that batch; a 429 defers every remaining batch. `"data": null` and `"list": null` are treated as empty lists. Observed codes in the non-retryable group: `40000` post not found or missing authorization (creative falls back to `identity/video/get/`, see the endpoint table), `40001` app lacks permission, `40002` invalid or missing parameter.

---

## Transform

Every transform validates columns first (`required_cols` / `actual_cols` / `missing_cols` / `extra_cols`), raises `ValueError` on an empty DataFrame or missing required columns, and works on `df.copy()`.

### Insights

- Required column: `stat_time_day` only, because the request already fixes metrics and dates.
- Metrics are parsed with `pd.to_numeric(..., errors="coerce").fillna(0)` (values such as `-` become `0`), then cast to fixed types: `spend` → `float64`, every other metric → `int64`. Every monthly table therefore has the same schema.
- **REACH campaigns:** rows with `objective_type = REACH` get `result = impressions`. Reach is deduplicated by TikTok in an undisclosed way and cannot be summed across days, adgroups or ads, so it is never stored. `objective_type` is kept in the raw table.
- `stat_time_day` becomes `date` (UTC timestamp floored to the day), `year` and `month` (`YYYY-MM`); `stat_time_day` is dropped. Dates are in the advertiser account time zone and are not converted.

### Campaign metadata

- Required columns: `advertiser_id`, `campaign_id`, `campaign_name`.
- Adds `platform = "TikTok"`.
- Splits `campaign_name` by `|` (0-based): 0 `objective`, 1 `budget_group`, 2 `region`, 3 `category_level_1`, 6 `optimization`, 7 `track`, 8 `pillar`, 9 `group`. Missing parts become `unknown`. This `objective` is a naming convention value, not the API objective (`objective_type`).

### Ad metadata

- Required columns: `advertiser_id`, `adgroup_id`, `adgroup_name`, `ad_id`.
- Splits `adgroup_name` by `|`: 0 `location`, 1 `gender`, 2 `age`, 3 `audience`, 4 `format`, 5 `strategy`, 6 `angle`, 7 `content`, 8 `type`. Missing parts become `unknown`.

---

## Load

Every load function returns early with a warning on an empty DataFrame, otherwise calls `InternalGoogleBigqueryLoader().load(...)` with `mode="upsert"` (see [plugins.md](plugins.md)).

Raw tables live in `{PROJECT}.{COMPANY}_dataset_tiktok_api_raw` and are named `{COMPANY}_table_tiktok_{DEPARTMENT}_{ACCOUNT}_{suffix}`.

| Suffix | Grain | UPSERT keys | Partition | Cluster |
|---|---|---|---|---|
| `campaign_m{MM}{YYYY}` | day × campaign | `date` | `date` (day) | `campaign_id` |
| `ad_m{MM}{YYYY}` | day × ad | `date` | `date` (day) | `ad_id` |
| `campaign_metadata` | campaign | `advertiser_id`, `campaign_id` | – | `campaign_id` |
| `ad_metadata` | ad | `advertiser_id`, `ad_id` | – | `ad_id` |
| `ad_creative` | ad | `advertiser_id`, `ad_id` | – | `ad_id` |

- Insights use one table per month; the UPSERT key `date` replaces whole days.
- Metadata and creative keep only the latest values per ID.
- The table schema is inferred from the first DataFrame written; the loader does not add columns later, so a schema change requires dropping the affected tables.
