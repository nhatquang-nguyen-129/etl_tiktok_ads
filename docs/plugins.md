# Internal Google BigQuery Loader

## Purpose

- Write a `pandas.DataFrame` into a Google BigQuery table through one reusable class, `InternalGoogleBigqueryLoader`
- Create the dataset and the table on first write, with schema inferred from the DataFrame
- Support `insert` (append) and `upsert` (delete by keys, then append)
- Support daily time partitioning and clustering

`plugins/google_bigquery.py` is a verbatim copy of the plugin in `etl-facebook-ads`; keep both copies identical.

---

## Interface

```python
InternalGoogleBigqueryLoader().load(
    df=df,
    direction="project.dataset.table",
    mode="upsert",
    keys=["advertiser_id", "ad_id"],
    partition={"field": "date"},
    cluster=["ad_id"],
)
```

| Argument | Description |
|---|---|
| `df` | DataFrame to write |
| `direction` | Fully qualified table ID `project.dataset.table` |
| `mode` | `insert` or `upsert` |
| `keys` | Required for `upsert`; columns identifying rows to replace |
| `partition` | Optional; `{"field": "<column>"}` creates daily time partitioning on that column |
| `cluster` | Optional; list of clustering columns |

---

## Workflow

1. **Initialize client:** split `direction` into `project.dataset.table` (any other format raises) and create `bigquery.Client(project=project)`.
2. **Dataset:** `get_dataset()`; on `NotFound`, create it in `asia-southeast1` with `exists_ok=True`.
3. **Table:** `get_table()`; on `NotFound`, infer the schema and create the table with the requested partitioning and clustering.
4. **Conflict:** apply `insert` or `upsert` (below).
5. **Write:** `load_table_from_dataframe()` with `WRITE_APPEND`; any failure raises `RuntimeError`.

### Schema inference

| Rule | BigQuery type |
|---|---|
| Column name ends with `_id` (or is `id`) | `STRING` |
| Integer dtype | `INT64` |
| Float dtype | `FLOAT64` |
| Boolean dtype | `BOOL` |
| Datetime dtype | `TIMESTAMP` |
| Object dtype whose values parse as dates, timestamps or numbers | `DATE`, `TIMESTAMP` or numeric |
| Anything else | `STRING` |

The schema is fixed when the table is created. Later writes append with that schema and do not add columns, so new columns require dropping the table first. The ETL casts metrics to fixed dtypes so every monthly table gets the same schema.

### Conflict handling

- `insert`: no deletion; rows are appended and duplicates are possible.
- `upsert`:
  - `keys` must be provided and present in the DataFrame, otherwise `ValueError`.
  - Deletion is skipped when the table did not exist before this write or no non-null key value is found.
  - One key: `DELETE ... WHERE key IN UNNEST(@values)` with values cast to the column type.
  - Several keys: distinct key tuples are written to a temporary table, rows are deleted with `WHERE EXISTS` on all keys, then the temporary table is dropped.
  - Deletion and append are two separate jobs, not one transaction. A failure between them leaves the keys deleted until the next run; scheduled re-runs (`today`, `last3days`) restore the data.
