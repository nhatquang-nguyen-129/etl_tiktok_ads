# CLAUDE.md — ETL TikTok Ads

> File gồm 3 phần:
> - **Phần 1 — Quy chuẩn ETL chung:** copy được nguyên văn sang repo khác.
> - **Phần 2 — Riêng cho `etl_tiktok_ads`:** phạm vi, dữ liệu và TikTok Business API của repo này.
> - **Phần 3 — Nhật ký can thiệp của Claude:** các lỗi đã sửa ở repo này, kèm bảng tham chiếu từ `etl-facebook-ads` dùng làm danh sách kiểm tra.
>
> Khi Phần 1 và Phần 2 mâu thuẫn, **Phần 2 được ưu tiên**.

---

# PHẦN 1 — QUY CHUẨN ETL CHUNG

## Ngôn ngữ

Giao tiếp với người dùng bằng **tiếng Việt**. Code, tên biến, docstring, log, commit message và `docs/` bằng tiếng Anh.

## Nguyên lý ETL pipeline

```
main (MODE cố định) ────────┐
                            ├─► dags (start_date, end_date) ─► extract ─► transform ─► load ─► plugins
backfill (ngày tự do) ──────┘
```

| Tầng | Trách nhiệm |
|---|---|
| `auth` | Xác thực. Chỉ dùng cho ETL cần xác thực riêng (vd. Google token generator); ETL khác để trống |
| `extract` | Làm việc trực tiếp với API: khởi tạo client, gọi API, đóng gói dữ liệu thành DataFrame |
| `transform` | Biến đổi dữ liệu theo tuỳ chỉnh |
| `load` | Gọi plugin để gửi dữ liệu đi |
| `dags` | Quản lý quy trình theo timeline: nhận `start_date`, `end_date` và các tham số liên quan, xử lý **tuần tự insights trước**, rồi **tổng hợp các ID phát sinh thay đổi** để lấy metadata tương ứng |
| `main` | Chạy DAG theo một số `MODE` cố định (`today`, `last3days`, …) |
| `backfill` | Chạy DAG tự do theo khoảng ngày bất kỳ |

## Quy ước chung

- Mỗi nguồn dữ liệu **một repo**; mỗi tài khoản (ad account, Page, …) **một Cloud Run Job**, chạy định kỳ bằng Cloud Scheduler.
- **Không tạo file utils / helper / file `.py` phụ.** Mỗi hàm extract **tự khởi tạo** client và **tự xử lý lỗi** ngay trong thân hàm; `main.py` / backfill tự gọi Secret Manager; DAG tự viết vòng retry và chuỗi direction. Chấp nhận lặp code để mỗi file đọc độc lập được.
- Load luôn **UPSERT idempotent**.
- Lỗi mang cờ `retryable`; chỉ lỗi `retryable=True` được retry, vòng retry viết trực tiếp trong DAG.
- Token không bao giờ được in ra log.
- Unit test không gọi API thật.

## Naming Convention

Tên gọi dùng để **mô tả behavior của code**: đọc tên là biết code làm gì, không cần mở thân hàm.

| Đối tượng | Quy tắc | Ví dụ đúng | Ví dụ sai |
|---|---|---|---|
| Function | Các từ phân tách bằng dấu gạch dưới (underscore), **đúng 3 từ** | `extract_page_insights` | `extractPageInsights`, `extract_insights` |
| Class | **TitleCase** viết liền, không dấu cách, không gạch dưới | `InternalGoogleBigqueryLoader` | `internalGoogleBigqueryLoader`, `Google_Bigquery_Loader` |

## Văn phong code Python

### Điểm chính

1. **Bố cục file:** mở đầu bằng khối `ROOT_FOLDER_LOCATION` + `sys.path.append`; import chia nhóm stdlib → thư viện ngoài → module nội bộ; import nhiều tên thì mỗi tên một dòng trong ngoặc; biến môi trường đọc ở đầu module thành hằng viết hoa.
2. **Một file một hàm public**, tên file trùng tên hàm (`{extract|transform|load}_{entity}.py`, `_dags_{entity}.py`, `dags_{source}.py`). **Không helper / utils / hàm phụ** — chấp nhận lặp code để mỗi file đọc độc lập được.
3. **Trình bày thoáng:** mỗi câu lệnh cách nhau một dòng trống; tham số hàm, list, dict, set viết **mỗi phần tử một dòng** kèm dấu phẩy cuối; chuỗi dùng nháy kép.
4. **Docstring cố định cho cả Function lẫn Class:** tiêu đề → `---` → `Principles:` **đúng 5 ý** rất ngắn gọn → `---` → `Returns:`.
5. **Log bằng `print`** (không `logging`), dạng `{emoji} [{TAG}] {câu}`; emoji có nghĩa cố định: 🔄 bắt đầu bước (`Trigger to …`), 🔍 khởi tạo client / gọi API / đọc secret, ✅ thành công (`Successfully …`), ⚠️ lỗi được retry hoặc dữ liệu rỗng, ❌ lỗi dừng job.
6. **Câu log:** lỗi theo mẫu `Failed to … due to … then …`; câu đang chạy kết thúc `...`, câu hoàn tất kết thúc `.`; chuỗi tách nhiều dòng, mỗi dòng f-string **bắt đầu bằng biến**; số đếm ghi `row(s)`, `{x}/{y}`.
7. **Extract:** hai khối có comment tiêu đề (`# Initialize … client`, `# Make … API call for …`), **tự khởi tạo client trong hàm**; xử lý lỗi theo thứ tự cố định token hết hạn → retryable → non-retryable → unknown; lỗi tạo bằng `error.retryable = …` rồi `raise error from e`.
8. **Transform:** mở đầu bằng khối kiểm tra cột `required_cols` / `actual_cols` / `missing_cols` / `extra_cols` kèm log shape, rồi `df = df.copy()`.
9. **DAG:** hằng cấu hình viết hoa **ngay trong hàm** (`DAGS_*_ATTEMPTS`); vòng retry viết tay `for attempt in range(1, N + 1)`; mốc comment `# Extract` / `# Transform` / `# Load` thụt lùi về mức 8 khoảng trắng; chuỗi bảng đích trong biến `_…_direction`.
10. **Entrypoint:** kiểm tra env bằng `if not all([...])`, tự đọc Secret Manager, kết thúc bằng khối `# Entrypoint` + `try/except` + `traceback.print_exc()` + `sys.exit(1)`.

Chi tiết và code mẫu cho từng điểm ở các mục dưới.

### Bố cục file

- Mỗi file mở đầu bằng khối path cố định, rồi import theo thứ tự **stdlib → thư viện ngoài → module nội bộ**, mỗi nhóm cách một dòng trống:
  ```python
  import os
  import sys
  from pathlib import Path
  ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]   # [0] cho file ở root, [1] cho file trong thư mục con
  sys.path.append(str(ROOT_FOLDER_LOCATION))

  from datetime import (
      datetime,
      timedelta
  )
  import pandas as pd

  from facebook_business.api import FacebookAdsApi
  ```
- Import nhiều tên từ một module dùng ngoặc, **mỗi tên một dòng**.
- Biến môi trường đọc ở **đầu module** thành hằng số viết hoa: `COMPANY = os.getenv("COMPANY")`.
- **Một file = một hàm public**, tên file trùng tên hàm: `{extract|transform|load}_{entity}.py`. DAG con là `_dags_{entity}.py`, DAG tổng là `dags_{source}.py`. Không có hàm private / hằng module phụ.
- Giữa các hàm top-level chỉ **một dòng trống**.
- Dùng `print`, **không dùng `logging`**.

### Chữ ký hàm & docstring

- Tham số **mỗi cái một dòng**, có type hint, dấu phẩy cuối; có kiểu trả về (`-> pd.DataFrame`, `-> str`).
- DAG và load dùng **keyword-only** (`*,`); extract và transform nhận tham số thường.
- Docstring theo mục **Docstring** ngay dưới.

### Docstring (áp dụng cho cả Function lẫn Class)

- Phần mô tả (Description) nằm giữa cặp `"""` và `"""`, thụt lề theo khuôn: nhãn `Principles:` / `Returns:` ngang lề docstring, nội dung bên trong thụt thêm một tab (4 khoảng trắng).
- Thứ tự cố định: tiêu đề → `---` → **bắt đầu bằng `Principles:`** → `---` → **kết thúc bằng `Returns:`**.
- **Đúng 5 Principle**, đánh số theo thứ tự chạy, mô tả nguyên tắc hoạt động **rất ngắn gọn**: mở đầu bằng động từ nguyên mẫu, khoảng 3 đến 6 từ, không giải thích lý do, không dấu chấm cuối.
- `Returns:` của function ghi kiểu trả về, hoặc `None`; của class ghi kết quả của method public.
- Với class, Principles là mục lục của method public; method nội bộ (bắt đầu bằng `_`) không cần docstring riêng.
- Kiểm tra chính tả tiếng Anh trong docstring, comment và log.

  ```python
  class InternalGoogleBigqueryLoader:
      """
      Internal Google BigQuery Loader
      ---
      Principles:
          1. Initialize BigQuery client
          2. Check dataset existence
          3. Check table existence
          4. Resolve INSERT/UPSERT conflict
          5. Write data into table
      ---
      Returns:
          None
      """
  ```

  Hàm có giá trị trả về:

  ```python
      Returns:
          1. pandas.DataFrame:
              Flattened Facebook Page insights records
  ```

### Cách dòng

- **Mỗi câu lệnh cách nhau một dòng trống.**
- **Sau dòng mở khối có một dòng trống**: `if`, `elif`, `else`, `for`, `while`, `try`, `except`, `finally`, `with`. Riêng docstring nằm ngay dưới `def` / `class`.
- **Không cách dòng** giữa các import cùng nhóm, các hằng ở đầu file, và các phần tử trong list, dict, tham số.
- Comment tiêu đề có dòng trống phía trên, code nằm ngay phía dưới. Không để khoảng trắng thừa cuối dòng.

### Thụt lề

- Mỗi cấp **4 khoảng trắng**.
- Lời gọi và chữ ký hàm nhiều dòng: dấu `(` cuối dòng đầu, nội dung thụt một cấp, dấu `)` đứng riêng và thẳng lề với dòng đầu.
- Lời gọi ngắn giữ một dòng, vd. `time.sleep(wait_to_retry)`.
- Comment khối lớn (`# ETL for ...`) thụt 4. Comment bước con trong ETL / DAG (`# Extract`, `# Transform`, `# Load`, loại lỗi API) thụt **8**, kể cả khi code nằm sâu hơn.

### Print

- **Đi theo cặp:** một câu trước khi làm, một câu sau khi xong.
- Cấu trúc `{emoji} [{TAG}] {câu tiếng Anh}`. TAG theo tầng: `MAIN`, `BACKFILL`, `DAGS`, `EXTRACT`, `TRANSFORM`, `LOADER`, `PLUGIN`, `DBT`.

  | Tình huống | Emoji | Mẫu câu | Kết thúc |
  |---|---|---|---|
  | Bắt đầu một bước | 🔄 | `Trigger to ...` | `...` |
  | Khởi tạo, gọi API, truy vấn | 🔍 | `Extracting ...` (V-ing) | `...` |
  | Thành công | ✅ | `Successfully` + động từ quá khứ | `.` |
  | Rỗng, bỏ qua, sẽ thử lại | ⚠️ | `Failed to ... due to ... then ...` | `.` |

- Dòng đầu là **chuỗi thường** (không `f`), mỗi dòng sau là f-string **bắt đầu bằng một biến**. Tỉ lệ `{x}/{y}` tính là một biến.
- Số lượng ghi `row(s)`, `attempt(s)`, `{x}/{y}`. **Không in token.**

### Raise lỗi

- Câu lỗi: `❌ [{TAG}] Failed to {việc} due to {nguyên nhân} then {hệ quả}.` Phần `then` có thể bỏ. Lỗi được thử lại dùng ⚠️.

  | Loại | Khi nào |
  |---|---|
  | `EnvironmentError` | Thiếu biến môi trường |
  | `ValueError` | Sai đầu vào: thiếu cột, sai ngày, sai mode |
  | `TypeError` | Lệch kiểu dữ liệu |
  | `RuntimeError` | Lỗi khi chạy: API, BigQuery, Secret Manager, dbt |

- Lỗi dừng job thì `raise`. Trường hợp bỏ qua được thì print ⚠️ rồi `return` / `break`.
- Trong `except` luôn `raise ... from e`; in lỗi gốc bằng `{e}`, không dùng `{str(e)}`.
- Extract gắn cờ `error.retryable` rồi `raise error from e`; DAG đọc cờ này để quyết định thử lại.
- Không print lại câu sắp raise. Chỉ entrypoint in traceback và `sys.exit(1)`.

  ```python
      # Initialize Google BigQuery client
      try:

          print(
              "🔍 [PLUGIN] Initializing Google BigQuery client for project "
              f"{project}..."
          )

          self.client = bigquery.Client(project=project)

          print(
              "✅ [PLUGIN] Successfully initialized Google BigQuery client for project "
              f"{project}."
          )

      except Exception as e:

          raise RuntimeError(
              "❌ [PLUGIN] Failed to initialize Google BigQuery client for project "
              f"{project} due to "
              f"{e}."
          ) from e
  ```

### Extract

- Hai khối, mỗi khối có comment tiêu đề: `# Initialize {Source} ... client` và `# Make {Source} ... API call for ...`.
- Khối init bọc `try/except`; lỗi init luôn `retryable = False`.
- `fields` / `params` khai báo thành biến list/dict, **mỗi phần tử một dòng**, ngay trước lời gọi API.
- Xử lý lỗi API theo đúng thứ tự, mỗi nhánh có comment: `# Expired token` → `# Retryable API error` (HTTP ≥ 500 hoặc mã throttling, tập mã viết mỗi số một dòng) → `# Non-retryable API error` → `except Exception` với comment `# Unknown non-retryable error`. Mã lỗi cụ thể của từng API ghi ở Phần 2.
- Lỗi được tạo rồi gắn cờ trước khi raise:
  ```python
  error = RuntimeError("... then this request is eligible to retry.")

  error.retryable = True

  raise error from e
  ```
- Response API → `rows: list[dict]` → `pd.DataFrame(rows)`; log `Successfully extracted ... with {len(df)} row(s)`.

### Transform

- Mở đầu bằng khối validate cố định: log `Validating column(s) ...`, `if df.empty: raise ValueError(...)`, rồi `required_cols` / `actual_cols` / `missing_cols` / `extra_cols` (set, mỗi phần tử một dòng), log shape và số cột, `raise ValueError` nếu thiếu cột.
- `df = df.copy()` trước khi sửa; ép kiểu bằng `pd.to_numeric(..., errors="coerce").fillna(0)`; ngày → `date`, `year`, `month` (`%Y-%m`).
- Bỏ cột thô bằng `df.drop(columns=[...], errors="ignore")`. Kết thúc bằng log `Successfully transformed ... with {len(df)} row(s).`

### Load

- Khuôn cố định: kiểm tra `df.empty` → log `⚠️ ... loading will be suspended.` rồi `return`; log `🔄 [LOADER] Loading ...`; gọi `InternalGoogleBigqueryLoader().load(df=, direction=, mode="upsert", keys=[...], partition={...}, cluster=[...])`.

### DAG

- Hằng số cấu hình viết hoa **ngay trong hàm**: `DAGS_INSIGHTS_ATTEMPTS = 3`, `DAGS_INSIGHTS_COOLDOWN = 60`.
- Mỗi entity là một khối `# ETL for {Source} ... {entity}`, bên trong có các mốc comment `# Extract`, `# Transform`, `# Load` (thụt lề **lùi về mức 8 khoảng trắng** dù code nằm sâu hơn).
- Vòng retry viết tay: `for attempt in range(1, N + 1)` → `try` → `except` đọc `getattr(e, "retryable", False)` → raise khi không retry được hoặc hết lượt → `wait_to_retry = 60 + (attempt - 1) * 30` → `time.sleep`.
- Với danh sách ID: `remaining_*_ids` / `failed_*_ids` / `total_*_ids: set[str]`, gom kết quả vào `dfs_*` rồi `pd.concat(..., ignore_index=True)`.
- Chuỗi đích BigQuery là biến bắt đầu bằng gạch dưới, ghép bằng nhiều f-string:
  ```python
  _page_insights_direction = (
      f"{PROJECT}."
      f"{COMPANY}_dataset_facebook_social_raw."
      f"{COMPANY}_table_facebook_social_{DEPARTMENT}_{ACCOUNT}_page_insights"
  )
  ```
- DAG tổng chạy các DAG con bằng `ThreadPoolExecutor` + `future.result()`.

### Entrypoint (`main.py`, backfill)

- Kiểm tra env bằng `if not all([...]): raise EnvironmentError("❌ [MAIN] ...")`.
- Thứ tự: resolve khoảng ngày (MODE hoặc argparse) → init Secret Manager → đọc từng secret (mỗi secret một khối `secret_*_id` / `secret_*_name` / `try`) → `# Execute DAGS`.
- Cuối file:
  ```python
      # Entrypoint
  if __name__ == "__main__":

      try:

          main()

      except Exception:

          print("❌ [MAIN] Failed to execute ... due to...")

          traceback.print_exc()

          sys.exit(1)
  ```

### Plugin (class)

- Tên class theo mục **Naming Convention**; method public `load`, method nội bộ `_init_client`, `_check_*`, `_create_*`, `_handle_*`, `_write_*`.
- Các phần đánh số bằng comment `# 1.1. Initialize`, `# 1.2. Loader`, `# 1.3. Workflow`, `    # 1.3.1. ...`.

### Chuỗi, biến và tập hợp

- Chuỗi luôn dùng nháy kép; list/dict/set nhiều phần tử viết **mỗi phần tử một dòng** kèm dấu phẩy cuối.
- Tên biến tả rõ nghĩa và dài (`ad_insights_session`, `df_campaign_metadatas`, `secret_token_response`), ID luôn kiểu `str`.
- Chấp nhận lặp code giữa các file để mỗi file đọc độc lập được — **không gom helper**.

## Git, versioning & commit

### Branch

- Mỗi major version có một branch phát triển `branch_{X}x`. Không commit thẳng lên `main`.
- `main` = production; chỉ nhận code đã ổn định từ `branch_{X}x`.

### Versioning `X.Y.Z` (bắt đầu từ `1.0.0`)

| Phần | Tăng khi | Ví dụ | Reset |
|---|---|---|---|
| `X` (major) | Thay đổi **lớn về kiến trúc**: đổi cấu trúc raw/mart, đổi data contract với SaaS, đổi cơ chế auth/orchestration | `1.4.2 → 2.0.0` | `Y = 0`, `Z = 0`, mở branch mới `branch_{X}x` |
| `Y` (minor) | Thay đổi **vừa về tính năng**: thêm entity/metric/mart, thêm MODE, thêm bước DAG | `1.4.2 → 1.5.0` | `Z = 0` |
| `Z` (hotfix) | **Bản vá (hotfix)**: sửa lỗi nhỏ, không đổi tính năng | `1.4.2 → 1.4.3` | – |

- Bản phát hành chỉ tăng `Z` (`Z + 1`) gọi là **bản vá (hotfix)**.
- Nguồn version duy nhất: tag image trong `cloudbuild.yaml` (`_IMAGE: .../{repo}/vX.Y.Z`).
- Khi phát hành lên `main`: cập nhật `cloudbuild.yaml` và gắn git tag `vX.Y.Z`.

### Commit message

- **Đúng một câu tiếng Anh hoàn chỉnh**, **bắt đầu bằng động từ ở thì quá khứ** (Added, Updated, Fixed, Refactored, Removed, Renamed, Moved…).
- **Không dùng bất kỳ dấu câu nào**: không dấu phẩy, chấm, chấm phẩy, hai chấm, gạch nối, ngoặc, không có dấu chấm cuối câu. Không dùng tiền tố kiểu `feat:` / `fix:`.
- Nối các ý bằng từ nối như `and`, `with`, `for`, `to`, `in`, `from`.
- Không viết tên file có dấu chấm (vd. `dbt_project.yml`) — mô tả bằng chữ (vd. `dbt project config`).
- Một commit = một thay đổi có ý nghĩa; nếu câu cần quá nhiều `and` thì tách commit.
- **Không thêm bất kỳ dòng trailer nào** (kể cả `Co-Authored-By` ghi credit Claude) — message chỉ gồm đúng một câu.

Ví dụ đúng:

```
Added page insights extraction with metric fallback for deprecated metrics
Fixed duplicated post snapshots when post insights retry failed post ids
Updated dbt marts to expose followers count and engagement rate for SaaS dashboard
```

Ví dụ sai:

```
feat: add page insights            # tiền tố + không phải thì quá khứ
Added page insights, post insights # dấu phẩy
Fixed bug.                         # dấu chấm + không đủ ý
Add retry logic                    # không phải thì quá khứ
```

---

# PHẦN 2 — RIÊNG CHO `etl_tiktok_ads`

## 1. Mục tiêu

Lấy insights và metadata TikTok Ads theo từng tài khoản quảng cáo (advertiser), ghi raw vào BigQuery, chạy dbt ra 2 bảng mart (campaign và ad).

## 2. Vị trí trong hệ thống

```
TikTok Business API ─► etl_tiktok_ads ─► BigQuery raw ─► dbt ─► BigQuery mart ─► (bên đọc mart: xem mục 10)
                       (main / backfill)
```

- Bên đọc mart chưa xác định được từ code (xem mục 10). Mart có tên `all_all` và gộp mọi tài khoản, nên đổi tên / xoá cột, đổi grain hay đổi nghĩa metric phải coi là thay đổi data contract.

## 3. Trong phạm vi / Ngoài phạm vi

| Trong phạm vi | Ngoài phạm vi |
|---|---|
| Insights theo ngày cấp campaign và ad | Insights cấp advertiser, adgroup |
| Metadata campaign và ad (kèm tên adgroup trong ad metadata) | Metadata adgroup riêng |
| Ảnh bìa bài TikTok của từng ad (Spark Ads) | Tạo hoặc sửa quảng cáo trên TikTok |
| dbt mart | |

## 4. Cấu trúc repo

```
main.py                    # Entrypoint production, chạy theo MODE
backfill/                  # Chạy tay theo --start_date / --end_date
  backfill_tiktok_ads.py         # Cả hai DAG con
  backfill_campaign_insights.py  # Chỉ DAG campaign
  backfill_ad_insights.py        # Chỉ DAG ad
dags/
  dags_tiktok_ads.py             # DAG tổng, chạy song song 2 DAG con
  _dags_campaign_insights.py     # Campaign insights + campaign metadata + dbt
  _dags_ad_insights.py           # Ad insights + ad metadata + creative + campaign metadata + dbt
etl/                       # extract_* / transform_* / load_*; ad_creative không có transform
plugins/google_bigquery.py # Loader BigQuery: tạo dataset/bảng, UPSERT (bản chép từ etl-facebook-ads)
dbt/
  run.py                         # Gọi `dbt build` bằng subprocess
  dbt_project.yml, profiles.yml  # Cấu hình dbt (project `pipeline_tiktok_ads`), vars lấy từ env
  models/stg                     # Ephemeral: union bảng raw insights và metadata của mọi tài khoản
  models/int                     # Ephemeral: join insights với metadata
  models/mart                    # Bảng mart
auth/                      # Để trống
docs/                      # Hướng dẫn theo tầng (code là chuẩn khi lệch)
requirements/base.in       # Dependency trực tiếp ghim `==` giống etl-facebook-ads; base.txt bị gitignore
Dockerfile                 # Python 3.13, chạy pip-compile mỗi lần build
cloudbuild.yaml            # Chỉ build và push image, không deploy Job
kidsplaza.png              # Logo dùng trong README
```

- `.dockerignore` chép nguyên từ `etl-facebook-ads`: build context chỉ còn code, `requirements/base.in`, `dbt/` (không `venv/`, `.git/`, cache, `dbt/target`, `dbt/logs`).
- Luôn chạy từ thư mục gốc: `dbt/run.py` dùng `cwd="dbt"`, backfill chạy bằng `python -m backfill.<tên>`.
- Thư mục `dbt/` che package `dbt` của dbt-core: chỉ gọi dbt qua CLI, không import dbt-core trong Python.
- **`dbt/profiles.yml` ghi cố định GCP project, không đọc env `PROJECT`, là chủ ý, không sửa (K04):** repo chỉ phục vụ một project với naming convention thiết kế riêng. `dbt/run.py` chỉ dùng tham số `google_cloud_project` để in log. Đọc project từ env vẫn là lựa chọn tốt, sẽ đề xuất riêng sau (xem mục 10).

## 5. Luồng DAG

`dags_tiktok_ads` chạy **song song** 2 DAG con (`max_workers=2`). Bên trong mỗi DAG con là **tuần tự**:

| Bước | `dags_campaign_insights` | `dags_ad_insights` |
|---|---|---|
| 1. Insights từng ngày (extract → transform → load, nghỉ 60 giây giữa các ngày) | Gom `campaign_id` | Gom `ad_id` |
| 2. | Campaign metadata ← `campaign_id` | Ad metadata ← `ad_id` |
| 3. | – | Creative: ảnh bìa bài TikTok ← `ad_id` trong ad metadata (L08) |
| 4. | – | Campaign metadata ← `campaign_id` trong ad metadata |
| Cuối | `dbt build --select tag:mart,tag:campaign` | `dbt build --select tag:mart,tag:ad` |

- Selector có dấu phẩy là **giao** của các tag, nên mỗi DAG con chỉ dựng mart của mình.
- Insights retry 3 lần, chờ 60 rồi 90 giây. Ngày không có dữ liệu thì bỏ qua ngày đó.
- Metadata retry 3 lần, chờ 60 rồi 90 giây, chỉ gọi lại ID lỗi tạm thời (theo L07 của `etl-facebook-ads`): extract gọi từng ID, luôn trả DataFrame đủ cột và trả ID lỗi tạm thời qua `df.attrs["failed_*_ids"]`, `df.attrs["retryable"]`. Gặp HTTP 429 hoặc 3 ID lỗi tạm thời thì để các ID còn lại cho lần sau (`EXTRACT_FAILED_LIMIT = 3`). `advertiser/info` lỗi tạm thời thì mọi ID chuyển sang lần sau. ID lỗi vĩnh viễn và ID API trả danh sách rỗng thì **bỏ qua** kèm ⚠️, không gọi lại. Hết lượt mà còn ID lỗi thì bỏ qua các ID đó và đi tiếp. Token hết hạn, hoặc không lấy được dòng metadata nào, thì dừng DAG con.
- Creative retry 3 lần như metadata, chỉ gọi lại ad lỗi tạm thời; bài báo `40000` (ủy quyền Spark Ads hết hạn) thì lấy ảnh qua danh sách bài của identity (L16); bài lỗi vĩnh viễn khác, bài không tìm thấy trong danh sách hoặc ad không có bài TikTok thì bỏ qua kèm ⚠️; không lấy được dòng nào thì ⚠️ rồi đi tiếp, không dừng DAG (L08).
- Cả khoảng ngày không có ID nào: DAG con dừng sớm, không lấy metadata, không chạy dbt.
- **Hai DAG con chạy song song và cùng lấy campaign metadata là chủ ý, không sửa (K01):** giống `etl-facebook-ads`, song song để số liệu campaign và ad sát nhau nhất; mỗi DAG tự lấy metadata riêng. Dòng trùng của `campaign_metadata` được khử ở `stg_campaign_metadata` (L03).
- Tầng extract gắn cờ `retryable` đúng cho mọi chỗ gọi API (L01); metadata không còn dừng vì một ID lỗi (L02); creative rỗng không còn dừng DAG ad (L08).

## 6. Quy ước riêng

- **Env:** `PROJECT`, `COMPANY`, `DEPARTMENT`, `ACCOUNT`; `main.py` cần thêm `MODE`. `stg` tách department và account từ tên bảng theo `_` (vị trí 3 và 4), nên `COMPANY`, `DEPARTMENT`, `ACCOUNT` **không được chứa dấu gạch dưới**.
- **Tên hàm entrypoint:** `main()` và `backfill()` được miễn quy tắc 3 từ.
- **MODE** (giờ `Asia/Ho_Chi_Minh`):

  | MODE | Khoảng ngày |
  |---|---|
  | `today` | Hôm nay |
  | `last3days` / `last7days` | 3 / 7 ngày, kết thúc hôm qua |
  | `thismonth` | Từ ngày 1 đến hôm nay |
  | `lastmonth` | Trọn tháng trước |

- **Secret:** `{COMPANY}_secret_{DEPARTMENT}_tiktok_account_id_{ACCOUNT}` (advertiser_id) và `{COMPANY}_secret_all_tiktok_token_access_user` (token dùng chung cả công ty), bản `latest`.
- **Raw:** `{PROJECT}.{COMPANY}_dataset_tiktok_api_raw.{COMPANY}_table_tiktok_{DEPARTMENT}_{ACCOUNT}_{hậu tố}`. Insights chia **mỗi tháng một bảng** (`m{MM}{YYYY}`), partition ngày theo `date`; metadata và creative một bảng, không partition.
- **Mart:** `{COMPANY}_dataset_tiktok_api_mart.{COMPANY}_table_tiktok_all_all_{campaign|ad}_performance`, gộp mọi tài khoản và **dựng lại toàn bộ** mỗi lần chạy.
- **Múi giờ dữ liệu:** `stat_time_day` là ngày theo múi giờ tài khoản quảng cáo. Raw lưu `date` dạng TIMESTAMP 00:00 UTC, mart đổi về DATE. Không quy đổi sang giờ Việt Nam.
- **Vùng BigQuery:** `asia-southeast1`.

## 7. Bảng dữ liệu

UPSERT = DELETE theo khoá rồi `WRITE_APPEND`, không nằm trong một transaction. **Đây là chủ ý, không sửa (K02):** giống `etl-facebook-ads`, `today` và `last3days` chạy lại thường xuyên nên tự bù số thiếu; plugin dùng chung với `etl-facebook-ads`. Schema raw suy từ DataFrame lúc tạo bảng; cột kết thúc bằng `_id` luôn là STRING. **Kiểu metric cố định (L14):** transform ép `spend` thành `float64`, mọi metric đếm thành `int64`, nên mọi bảng tháng raw có cùng schema; `stg` `cast(spend as float64)`, mart có `spend` `FLOAT64` (trước 2026-12-16 là `INT64`). Đơn vị tiền nằm ở cột `currency` (lấy từ `advertiser/info/`), hiện mọi tài khoản là `VND`; không cộng `spend` của các `currency` khác nhau.

### Raw

| Hậu tố | Grain | Khoá UPSERT | Cột chính |
|---|---|---|---|
| `campaign_m{MM}{YYYY}` | ngày × campaign | `date` | `advertiser_id`, `campaign_id`, 11 metric ở mục 8 (`result` là tổng `result` của các adgroup, L11; campaign REACH là `impressions`, L15), `objective_type`, `date`, `year`, `month` |
| `ad_m{MM}{YYYY}` | ngày × ad | `date` | `advertiser_id`, `ad_id`, 11 metric ở mục 8 (campaign REACH là `impressions`, L15), `objective_type`, `date`, `year`, `month` (không có `campaign_id`, `adgroup_id`) |
| `campaign_metadata` | campaign | `advertiser_id`, `campaign_id` | `advertiser_name`, `currency` (L14), `campaign_name`, `operation_status`, `objective_type` (mục tiêu campaign của API, L10), `optimization_goal` (chung của các adgroup trong campaign, L10), `platform` (`TikTok`), các cột tách từ tên |
| `ad_metadata` | ad | `advertiser_id`, `ad_id` | `advertiser_name`, `currency` (L14), `ad_name` (tên trên Ads Manager, ad Smart+ lấy từ `smart_plus/ad/get/`, L13), `adgroup_id`, `adgroup_name`, `campaign_id`, `campaign_name`, `operation_status`, `ad_format`, `optimization_event`, `optimization_goal` (của adgroup, L09), `video_id`, `identity_type`, `identity_id`, `tiktok_item_id`, các cột tách từ tên adgroup |
| `ad_creative` | ad | `advertiser_id`, `ad_id` | `tiktok_item_id`, `video_cover_url` (`poster_url` của bài TikTok, link tạm thời hết hạn khoảng 24 giờ) |

Metadata chỉ giữ giá trị mới nhất. Cột tách từ tên theo dấu `|` (đếm từ 0, thiếu thì `unknown`):

- `campaign_name`: 0 `objective`, 1 `budget_group`, 2 `region`, 3 `category_level_1`, 6 `optimization`, 7 `track`, 8 `pillar`, 9 `group` (bỏ 4 và 5).
- `adgroup_name`: 0 `location`, 1 `gender`, 2 `age`, 3 `audience`, 4 `format`, 5 `strategy`, 6 `angle`, 7 `content`, 8 `type`.

Cột `objective` trong metadata là phần tách từ tên campaign, không phải objective của API (objective của API nằm ở `objective_type`, không lên mart).

### Mart

Cả hai partition theo `date`.

| | `..._campaign_performance` | `..._ad_performance` |
|---|---|---|
| Model | `mart_campaign_insights` | `mart_ad_insights` |
| Grain | ngày × campaign | ngày × ad |
| Cluster | `advertiser_id`, `campaign_id` | `advertiser_id`, `ad_id` |
| Thời gian | `date`, `month` (`YYYY-MM`), `year` | Như bên trái |
| Định danh | `department`, `account`, `advertiser_id`, `campaign_id`, `campaign_name`, `campaign_status` | `department`, `account`, `advertiser_id`, `campaign_id` (lấy từ ad metadata, L03), `adgroup_id`, `ad_id`, `ad_name`, `ad_status`, `video_id`, `video_cover_url` |
| Metric | `impressions`, `clicks`, `spend`, `currency`, `result`, `result_type`, `optimization_goal`, `engaged_view_15s`, `purchase`, `onsite_total_purchase`, `onsite_shopping`, `offline_shopping_events`, `messaging_total_conversation_tiktok_direct_message` | `impressions`, `clicks`, `spend`, `currency`, `result`, `result_type`, `optimization_event`, `optimization_goal`, `engaged_view_15s`, `purchase`, 4 metric như bên trái |
| Từ tên campaign | `platform`, `objective`, `budget_group`, `region`, `category_level_1`, `optimization`, `track`, `pillar`, `group` | Như bên trái |
| Từ tên adgroup | – | `adgroup_name`, `location`, `gender`, `age`, `audience`, `format`, `strategy`, `angle`, `content`, `type` |

- `*_status` theo `operation_status`: 🟢 `ENABLE` / `AUDIT`, ⚪ `DISABLE` / `PAUSED`, 🔴 `REJECT` / `DELETE` / `INVALID` / `FROZEN`, ❓ còn lại hoặc thiếu metadata.
- `stg_campaign_metadata`, `stg_ad_metadata` gộp metadata mọi tài khoản, giữ một dòng cho mỗi `department`, `account`, `advertiser_id` và ID; `int_*` join theo các khoá đó. Mart ad lấy `campaign_id` từ ad metadata.
- `stg_ad_creative` gộp creative mọi tài khoản như `etl-facebook-ads` (không cần `qualify` vì chỉ DAG ad ghi); `int_ad_insights` join theo `department`, `account`, `advertiser_id`, `ad_id` từ phía insights; `video_id` lấy từ ad metadata (L08).
- `video_cover_url` là link tạm thời của TikTok (`x-expires` khoảng 24 giờ sau khi lấy, kiểm chứng 2026-12-16). Ad còn trong khoảng ngày của lần chạy được lấy link mới; ad đã ngừng giữ link đã hết hạn. Muốn ảnh xem được lâu dài thì phải lưu ảnh lên GCS (xem mục 10).
- **ID ad:** `ad_id` của insights và metadata là ID creative. Với campaign Upgraded Smart+ (`campaign_automation_type = UPGRADED_SMART_PLUS_CREATIVE`), Ads Manager hiển thị `smart_plus_ad_id`, khác `ad_id`; hiện mỗi ad Smart+ có đúng một creative nên số liệu khớp từng ad. **Người dùng chốt:** không đưa `smart_plus_ad_id` lên mart. Tên ad trên Ads Manager là tên ad Smart+, nên `ad_name` lấy từ `smart_plus/ad/get/` (L13).
- `result` là metric `result` do TikTok tính theo mục tiêu tối ưu của adgroup. Cấp campaign API luôn trả `result` = 0 nên extract cộng `result` của các adgroup (L11). Nhãn `result_type` ở cả hai mart = `optimization_goal` (cấp campaign: mục tiêu chung của các adgroup, L10; cấp ad: của adgroup, L09). **Riêng campaign mục tiêu `REACH`** (L15, thay cách làm ở dbt của L12): reach do Ads Manager khử trùng theo cách không công bố, cộng qua ngày, adgroup hay ad đều sai, nên **không giữ reach ở bất kỳ tầng nào**: transform insights thấy `objective_type = REACH` (báo cáo trả trên từng dòng) thì ghi `result = impressions` ngay vào raw, giống `etl-facebook-ads`. `int_*` gắn `result_type` = `IMPRESSIONS` theo `objective_type` của chính dòng insights (không phụ thuộc metadata), còn lại `result_type` = `optimization_goal`; `optimization_goal` vẫn giữ `REACH`. Thiếu metadata thì dòng không phải REACH có `result_type` rỗng. `optimization_event` chỉ là sự kiện chuyển đổi: rỗng với mục tiêu `REACH`, `FOLLOWERS` và với mọi ad Smart+ (API không trả ở cấp ad). Không cộng chung `result` khác `result_type`.
- Hai mart có cùng chi phí ở hai cấp: không cộng `spend` của chúng với nhau.
- `onsite_total_purchase`, `onsite_shopping`, `offline_shopping_events`, `messaging_total_conversation_tiktok_direct_message` lên cả hai mart, `stg` ép `INT64` (L12). **Người dùng chốt:** `complete_payment` chỉ extract và ghi raw, không lên mart. Ngày 2026-12-16 cả 5 metric đều bằng 0 trong 30 ngày (`onsite_shopping` có lúc trả `-`, transform đổi thành 0).

## 8. Lưu ý TikTok Business API

- **Phiên bản:** `v1.3`, gốc `https://business-api.tiktok.com/open_api/v1.3/`. Gọi bằng `requests`, không dùng SDK.
- **Cách gửi request:** mọi endpoint dùng `GET`. `report`, `advertiser`, `campaign`, `adgroup`, `ad` đặt tham số trong **JSON body** (`requests.get(..., json=payload)`); TikTok có chính thức hỗ trợ GET kèm body không: chưa kiểm chứng, production đang chạy được. **Riêng `identity/get/`, `identity/video/info/`, `smart_plus/ad/get/` chỉ đọc query string** (`params=`): gửi body thì báo `40002 advertiser_id: value is required` (kiểm chứng 2026-12-16). Timeout `(30, 600)` giây (kết nối, đọc).
- **Insights:** `report/integrated/get/`, `report_type=BASIC`, `data_level=AUCTION_CAMPAIGN` hoặc `AUCTION_AD`, mỗi lần gọi một ngày (`start_date` = `end_date`).
  - Cấp campaign gọi thêm `data_level=AUCTION_ADGROUP` (dimensions `adgroup_id`, `stat_time_day`; metrics `result`, `campaign_id`) rồi cộng `result` theo campaign, vì `result` cấp campaign luôn 0 (L11). Lỗi của lần gọi này xử lý như lời gọi insights chính. Kiểm chứng 2026-12-16: tổng adgroup = tổng ad ở 223/223 campaign × ngày.
  - Dimensions: `campaign_id` hoặc `ad_id`, cùng `stat_time_day`.
  - Metrics: `result`, `spend`, `impressions`, `clicks`, `engaged_view_15s`, `purchase`, `complete_payment`, `onsite_total_purchase`, `offline_shopping_events`, `onsite_shopping`, `messaging_total_conversation_tiktok_direct_message`, cùng thuộc tính `objective_type` (mục tiêu campaign trên từng dòng, L15). Báo cáo không nhận `optimization_goal` (lỗi `40002`, kiểm chứng 2026-12-17 ở cả 3 cấp).
  - Phân trang: `page_size=1000`, tăng `page` tới `data.page_info.total_page` (L06); dừng sớm khi trang rỗng; thiếu `page_info` thì dừng khi trang trả về ít hơn 1000 dòng. Giới hạn `page_size` tối đa: chưa kiểm chứng.
  - Response `data.list[]` có `dimensions` và `metrics`, được làm phẳng thành một dòng. Transform ép metric về số bằng `pd.to_numeric(..., errors="coerce").fillna(0)`.
  - **`required_cols` của insights chỉ gồm `stat_time_day` là chủ ý, không sửa (K03):** giống `date_start`, `date_stop` ở `etl-facebook-ads`, chỉ bắt buộc cột ngày; extract đã khai báo rõ `metrics` và khoảng ngày, nên thiếu metric nào nghĩa là không có số đó thật.
- **Metadata:**

  | Endpoint | Cách gọi | Field / dữ liệu lấy |
  |---|---|---|
  | `advertiser/info/` | `advertiser_ids=[advertiser_id]`, mỗi lượt metadata gọi 1 lần | `name`, `currency` (trả mặc định, không cần `fields`; cùng response có `timezone`, tài khoản hiện tại là `Asia/Jakarta`, UTC+7) |
  | `campaign/get/` | Từng ID, `filtering.campaign_ids=[id]` | `advertiser_id`, `campaign_id`, `campaign_name`, `campaign_type`, `operation_status`, `objective_type` (`objective` cũ luôn trả `LANDING_PAGE`, L10) |
  | `ad/get/` | Từng ID, `filtering.ad_ids=[id]` | `ad_id`, `ad_name` (chỉ dùng cho ad không phải Smart+; với Smart+ là caption + `_` + tên ad do TikTok tự ghép, L13), `smart_plus_ad_id`, `adgroup_id`, `adgroup_name`, `campaign_id`, `campaign_name`, `operation_status`, `create_time`, `ad_format`, `optimization_event`, `video_id`, `identity_type`, `identity_id`, `tiktok_item_id` |
  | `adgroup/get/` | Ad metadata: theo lô 100 ID, `filtering.adgroup_ids` (L09). Campaign metadata: theo lô 100 campaign, `filtering.campaign_ids`, `page_size=1000`, phân trang theo `total_page` (L10) | `adgroup_id`, `campaign_id`, `optimization_goal`. Campaign có nhiều goal khác nhau thì để trống kèm ⚠️ (2026-12-16: 125/125 campaign chỉ một goal) |
  | `smart_plus/ad/get/` | Query string, theo lô 100 `smart_plus_ad_id` (lấy từ `ad/get/`), `filtering` mã hoá JSON | `smart_plus_ad_id`, `ad_name` → `ad_name` của ad Smart+ (L13) |
  | `identity/get/` | Query string, 1 lần mỗi lượt creative, trả mọi identity trong một lần gọi (415 identity, không phân trang) | `identity_id`, `identity_authorized_bc_id` (bắt buộc khi gọi bài `BC_AUTH_TT`) |
  | `identity/video/info/` | Query string, từng bài (`identity_type`, `identity_id`, `item_id`), bài trùng chỉ gọi một lần | `video_detail.video_info.poster_url` → `video_cover_url` |
  | `identity/video/get/` | Dự phòng khi `identity/video/info/` báo `40000` (L16): query string, mỗi identity một lượt, phân trang theo `cursor` / `has_more` (khoảng 19 bài mỗi trang dù `count` lớn hơn), tối đa 30 trang, dừng khi tìm đủ bài | `video_list[].item_id`, `video_info.poster_url` → `video_cover_url`; `auth_info.auth_end_time` cho biết hạn ủy quyền |

  Ảnh bìa: ad của tài khoản đều là bài TikTok (Spark Ads, `identity_type` là `AUTH_CODE` hoặc `BC_AUTH_TT`), `video_id` và `image_ids` rỗng, nên không lấy được từ thư viện video. Ngày 2026-12-16: 705/707 ad có `tiktok_item_id` (2 ad `LIVE_CONTENT` không có); 73/75 ad có chi tiêu trong 30 ngày lấy được ảnh (99,2% `spend`). Cần quyền **Read identity** (Creative management → TikTok posts management) của app; đã bật và ủy quyền lại token chung ngày 2026-12-16. oEmbed công khai của TikTok không trả `thumbnail_url` (kiểm chứng cùng ngày), không dùng.

  `ad/get/` và `campaign/get/` có trả về đối tượng đã xoá không: chưa kiểm chứng.
- **Nhận biết lỗi:** TikTok có thể trả HTTP 200 nhưng báo lỗi qua trường `code` trong JSON. Mỗi chỗ gọi API có hai khối: khối `try` chỉ gồm `requests.get`, `raise_for_status()`, `resp.json()`; khối kiểm tra `code` nằm **ngoài** `try`, nên lỗi gắn cờ ở đó đi thẳng lên DAG, không bị `except Exception` bọc lại. Mọi `code != 0` là lỗi:

  | Nhóm | Mã trong code | Xử lý |
  |---|---|---|
  | Token hết hạn / không hợp lệ | `code` `40100`, `40101` | Dừng, `retryable = False` |
  | Retryable | `code` `40102`, `50000`, `50001`; HTTP ≥ 500 hoặc 429; `Timeout`, `ConnectionError`, `ChunkedEncodingError`, `JSONDecodeError` (trang lỗi HTML, hoặc JSON hợp lệ nhưng không phải object, L07) | `retryable = True`; riêng metadata (`advertiser/info` và vòng lặp từng ID) thì in ⚠️ và trả ID qua `df.attrs["failed_*_ids"]` để DAG gọi lại |
  | Còn lại | Mọi `code` khác 0, HTTP 4xx khác 429, lỗi không xác định | `retryable = False`; riêng vòng lặp từng ID của metadata thì in ⚠️ và bỏ qua ID |

  `"data": null` hoặc `"list": null` được coi là danh sách rỗng. `advertiser/info` trả danh sách rỗng thì `advertiser_name` để trống kèm ⚠️, không dừng (L07).

  Ý nghĩa thật của từng mã (vd. mã nào là throttling) chưa kiểm chứng với tài liệu TikTok; repo không có tài liệu mã lỗi. **Giữ nguyên tập mã hiện tại cho tới khi có bằng chứng rõ, là chủ ý, không sửa (K06).** Ngày 2026-12-14: trang Return codes của `business-api.tiktok.com` chỉ hiển thị bằng JavaScript nên không đọc được; nguồn bên thứ ba mâu thuẫn về `40100` (rate limit theo SleekFlow, kodahq; token không hợp lệ theo Adskull). Cách kiểm chứng: đọc `message` đi kèm mã trong log Cloud Run Job (lọc `"with error code"`) (xem mục 10). Mã đọc được từ `message` thật ngày 2026-12-16 (đều thuộc nhóm Còn lại): `40000` không tìm thấy bài hoặc thiếu thông tin ủy quyền (ngày 2026-12-17: ủy quyền Spark Ads `AUTH_CODE` đã hết hạn dù bài còn, creative chuyển sang dự phòng, L16), `40001` app thiếu quyền endpoint, `40002` sai hoặc thiếu tham số.
- **Bảo mật token:** token gửi qua header `Access-Token`, không nằm trên URL hay body. Lỗi của `requests` chỉ ghi URL, nên `{e}` không chứa token, vì vậy **áp dụng quy tắc raise của Phần 1** (`raise ... from e`), không cần ngoại lệ `from None` như `etl-facebook-ads`. Message lỗi do TikTok trả về có thể lặp lại token không: chưa kiểm chứng.
- **Giới hạn gọi API:** code không đọc header hạn mức, chỉ nghỉ 60 giây giữa các ngày insights; metadata và creative gọi từng ID / từng bài liên tục, không nghỉ.

## 9. Chưa theo chuẩn Phần 1

**Đây là nợ cần sửa. Code mới không được bắt chước.**

Rà soát lần đầu theo Phần 1, Phần 2 và bảng tham chiếu `etl-facebook-ads`. Cột **Bằng chứng**: *Chắc chắn* = đã chứng minh bằng code hoặc kiểm thử với response giả; *Nghi ngờ* = cần kiểm tra trên BigQuery hoặc tài liệu TikTok. Mã `D` / `V` chỉ dùng để tham chiếu khi duyệt, sắp theo mức nghiêm trọng.

### Ảnh hưởng dữ liệu hoặc bảo mật

Không còn nợ ở nhóm này (D9 sửa ở L10, D10 sửa ở L14).

### Văn phong và vận hành

| Mã | File:dòng | Quy tắc bị lệch | Bằng chứng | Cách sửa đề xuất |
|---|---|---|---|---|
| V2 | `etl/extract_ad_metadata.py:253`; `extract_campaign_metadata.py:241` | Gọi API từng ID một: 500 ad tốn 500 lượt gọi, không nghỉ | Chắc chắn về code; `adgroup/get/` nhận 100 ID mỗi lần lọc (kiểm chứng 2026-12-16), `ad/get/`, `campaign/get/` chưa kiểm chứng | Gom ID theo lô trong `filtering`, sau khi kiểm chứng giới hạn |
| V10 | `etl/extract_*.py` | Lệch khuôn extract của Phần 1: header nằm dưới comment `# Validate input`; `payload` viết một dòng (`{"advertiser_ids": [advertiser_id]}`); comment loại lỗi thụt không đều. Khuôn `# Initialize … client` cần chốt cho `requests` (xem Phần 2 mục 10) | Chắc chắn | Theo khuôn chốt với người dùng |
| V13 | Toàn repo | Chưa có unit test, dbt test, git tag version | Chắc chắn | Bổ sung dần, ưu tiên extract (retry) và transform |

## 10. Việc còn mở

- **Mã lỗi TikTok (giữ nguyên, K06):** `40100`, `40101`, `40102`, `50000`, `50001` có đúng nghĩa như code đang xếp nhóm không? Mã throttling của TikTok là mã nào, có đang bị coi là token hết hạn không (nguồn bên thứ ba cho rằng `40100` có thể là rate limit)? Chỉ đổi khi có tài liệu chính thức hoặc `message` thật trong log.
- **Bên đọc mart:** mart được hệ thống nào đọc (SaaS, Looker Studio, …)? Nếu có hệ thống ngoài đọc thì đổi tên / xoá cột, đổi grain hay đổi nghĩa metric là thay đổi major.
- **GET kèm JSON body:** `identity/*` bắt buộc query string; các endpoint còn lại có cần chuyển sang query string theo tài liệu TikTok không?
- **Ảnh bìa lâu dài:** `video_cover_url` hết hạn khoảng 24 giờ; phương án lưu ảnh lên GCS ghi ở mục 11, chờ đánh giá. Ad không phải bài TikTok (video tải lên, ảnh, `LIVE_CONTENT`) chưa có nguồn ảnh bìa: hiện tài khoản không có ad loại này ngoài 2 ad `LIVE_CONTENT`.
- **`dbt/profiles.yml` đọc project từ env (K04):** đề xuất riêng sau.
- **Xử lý riêng sau:** quảng cáo / campaign đã xoá có được insights và metadata trả về đủ không; production có bao nhiêu tài khoản, các Job có chạy trùng giờ không (mọi Job dựng lại cùng bảng mart).
- **Hạ tầng:** lịch Scheduler, MODE từng Job, timeout Cloud Run và cách deploy không có trong repo. Người dùng cho biết (2026-12-16): Scheduler chỉ chạy MODE `today` và `last3days`; dữ liệu cũ hơn gần như không cập nhật lại.


## 11. Định hướng phiên bản sau

**Chưa triển khai, chờ đánh giá.** Ghi lại để cân nhắc khi lên `3.0.0`.

### Lưu ảnh bìa lên GCS

- **Vấn đề:** `poster_url` của TikTok hết hạn khoảng 24 giờ sau khi lấy (link Facebook sống lâu hơn). Ad chỉ được lấy lại ảnh khi có insights trong khoảng ngày của lần chạy (`today`, `last3days`), nên ảnh của ad cũ hơn vài ngày không còn xem được. Người dùng thường xem ảnh của ad trong 7 đến 14 ngày gần nhất và tạm chấp nhận mất ảnh cũ như Facebook.
- **Luồng:** `identity/video/info` lấy `poster_url` → tải ảnh trong lúc link còn hạn → upload `gs://<bucket>/tiktok/<advertiser_id>/<tiktok_item_id>.jpg` → ghi link GCS vào raw `ad_creative` → mart.
- **Thiết kế dự kiến:**
  - Tên file theo `tiktok_item_id`: mỗi bài tải một lần, file đã có thì bỏ qua (không cần gọi lại `identity/video/info`).
  - Đúng tầng Phần 1: extract chỉ lấy `poster_url`; `load_ad_creative` gọi plugin mới (vd. `plugins/google_cloud_storage.py`, lớp `InternalGoogleCloudStorageUploader`) upload ảnh, thay link, rồi mới ghi BigQuery. Có thể dùng chung plugin cho các repo khác như `google_bigquery.py`.
  - Lỗi tải hoặc upload: lỗi tạm thời thì retry; lỗi hẳn thì giữ link TikTok kèm ⚠️, không dừng DAG.
- **Cần quyết trước khi làm:**
  - Cách mở quyền xem: bucket public (`allUsers` đọc, dashboard nào cũng hiện được; org policy *Public access prevention* có thể chặn, chưa kiểm chứng), bucket riêng (chỉ người có quyền xem, dashboard có thể không hiện ảnh), signed URL (tối đa 7 ngày, không giải quyết gốc vấn đề).
  - Cột mart: giữ `video_cover_url` nhưng đổi nghĩa giá trị, hay thêm cột mới.
  - Dọn ảnh cũ bằng lifecycle rule của bucket (vd. sau 14 ngày) hay giữ mãi.
- **Hạ tầng đi kèm:** bucket ở `asia-southeast1`; service account của Cloud Run Job cần quyền ghi và đọc bucket; ghim `google-cloud-storage` vào `requirements/base.in`.
- **Chi phí ước tính mỗi tháng** (đơn giá GCS Standard Singapore theo hiểu biết ngày 2026-12-16, **chưa kiểm chứng giá hiện hành**; free tier 5 GB chỉ áp dụng vùng US):

  | Hạng mục | Giả định | Chi phí |
  |---|---|---|
  | Lưu trữ | ~700 ảnh × ~150 KB ≈ 0,1 GB | ≈ $0,002 |
  | Upload (Class A) | ~30 bài mới mỗi ngày | ≈ $0,005 |
  | Kiểm tra file đã có (Class B) | ~100 lượt mỗi ngày | ≈ $0,001 |
  | Băng thông khi xem dashboard | 100 lượt mở × 50 ảnh × 150 KB mỗi ngày ≈ 22 GB, ~$0,12/GB | ≈ $2–3 |
  | Cloud Run chạy thêm | ~30 ảnh mỗi ngày | Vài cent |

  Tổng khoảng $1–3 mỗi tháng, chủ yếu là băng thông theo số lượt xem. Chi phí chính là công triển khai và vận hành thêm một thành phần (bucket, IAM, plugin).
- **Thay đổi version:** thêm hạ tầng GCS là thay đổi kiến trúc, dự kiến `3.0.0`.

---

# PHẦN 3 — NHẬT KÝ CAN THIỆP CỦA CLAUDE

- **Mục đích:** ghi lại lỗi Claude đã sửa ở `etl_tiktok_ads`, làm danh sách kiểm tra khi rà soát ETL chưa có AI can thiệp. Khi rà soát, đi theo cột **Cách phát hiện ở ETL khác**.
- **Mốc:** `v2.0.2` là bản cuối chưa có AI can thiệp.
- **Quy tắc:** mỗi lần sửa code, Claude thêm một dòng vào cuối bảng phù hợp và xoá nợ tương ứng ở mục 9. Không sửa hay xoá dòng cũ; sửa lại thì thêm dòng mới và nhắc mã cũ.
- **Version:** ghi `Chưa phát hành` cho tới khi có version chính thức. Riêng cột này được cập nhật.

## Sửa logic

| Mã | Version | Lỗi và hậu quả | Cách phát hiện ở ETL khác | Cách đã sửa |
|---|---|---|---|---|
| L01 | Chưa phát hành | **Retry ở tầng extract không bao giờ chạy** (D1). Ba nguyên nhân: (1) lỗi API gắn `retryable = True` được `raise` bên trong `try` nên bị `except Exception` cuối bắt lại và gói thành `retryable = False`; (2) `if e.response` luôn sai vì `requests.Response` lỗi có giá trị boolean `False`, nên `status` là `None` và HTTP 5xx thành lỗi không retry; (3) timeout, mất kết nối (metadata, creative) và trang lỗi HTML với HTTP 200 (mọi file) rơi vào nhánh không retry. Một lỗi tạm thời làm DAG con dừng trước dbt, các ngày sau không được nạp, mart giữ số cũ; nặng nhất với backfill dài và `thismonth` / `lastmonth` | Tìm `raise error` nằm trong cùng `try` với một `except Exception`; tìm `if e.response else`; trong log tìm `HTTP error None` và `due to ⚠️ [EXTRACT]`. Giả lập response mã lỗi retry, HTTP 503, timeout, HTML rồi đọc cờ `retryable` | 7 chỗ gọi API trong 5 file extract tách hai khối: `try` chỉ gồm `requests.get`, `raise_for_status()`, `resp.json()`; kiểm tra `code` nằm ngoài `try`. Dùng `e.response is not None`; HTTP ≥ 500 và 429, `Timeout`, `ConnectionError`, `ChunkedEncodingError`, `JSONDecodeError` là retryable; vòng lặp từng ID của metadata in ⚠️ rồi bỏ qua ID. Tập mã lỗi, payload, phân trang, DataFrame trả về không đổi |
| L02 | Chưa phát hành | **Metadata dừng cả DAG con vì một ID** (D2, phần metadata của D3, V1). (1) Một ID lỗi vĩnh viễn (HTTP 4xx, mã lỗi không retry, lỗi lạ) làm cả lượt extract `raise`, mất các ID đã lấy; (2) lần thử không lấy được dòng nào thì extract trả `pd.DataFrame()` không cột, DAG đọc `df["campaign_id"]` lỗi `KeyError`, bị coi là không retry; (3) DAG coi mọi ID không có trong kết quả là lỗi, nên ID mà API trả danh sách rỗng (có thể là đối tượng đã xoá) bị gọi lại rồi rơi vào (2): chỉ một quảng cáo như vậy trong khoảng ngày làm DAG con dừng ở mọi lần chạy; (4) vẫn chờ sau lần thử cuối. Hậu quả: metadata và mart không cập nhật | Trong DAG, tìm `set(df[...])` hoặc `df["..."]` đọc ngay sau extract mà không kiểm tra `df.empty`, và `failed = remaining - success`; trong extract metadata, tìm `raise` trong vòng lặp từng ID. Giả lập một ID lỗi 4xx, mọi ID lỗi 5xx, một ID trả danh sách rỗng | Theo L07 của `etl-facebook-ads`, điều chỉnh cho TikTok: 2 file extract metadata luôn trả DataFrame đủ cột, ID lỗi tạm thời trả qua `df.attrs["failed_*_ids"]` và `df.attrs["retryable"]`; HTTP 429 hoặc 3 ID lỗi tạm thời thì hoãn các ID còn lại (Facebook hoãn theo mã throttling, mã của TikTok chưa biết); `advertiser/info` lỗi tạm thời thì mọi ID sang lần sau; ID lỗi vĩnh viễn và ID trả rỗng thì bỏ qua kèm ⚠️; token hết hạn vẫn dừng. 3 vòng metadata trong 2 DAG đọc `df.attrs`, chỉ gọi lại ID lỗi tạm thời, chỉ chờ khi còn lượt, dừng khi không có dòng nào. Field gửi lên API và DataFrame khi thành công không đổi |
| L03 | Chưa phát hành | **Mart sai tên, trạng thái và có thể nhân đôi `spend`** (D4, D5, D6). (1) Mart `all_all` gộp insights mọi tài khoản và dựng lại toàn bộ mỗi lần chạy, nhưng `int_*` chỉ join metadata của tài khoản đang chạy: tài khoản khác mất tên, trạng thái, phân loại (NULL / ❓); (2) hai DAG con cùng UPSERT `campaign_metadata` (K01, K02), dbt join thẳng bảng raw không khử dòng trùng: hai dòng cho một campaign làm **`spend` nhân đôi** ở cả hai mart; (3) mart ad lấy `campaign_id` từ campaign metadata nên campaign thiếu metadata (vd. bị bỏ qua ở L02) thì `campaign_id` là NULL dù ad metadata có | Trong `dbt/models`, tìm bảng raw được join bằng `var('account')` / `var('department')` trong khi `stg` gộp bằng `LIKE` và mart tên `all_all`; tìm bảng metadata nhiều DAG song song cùng ghi mà dbt không `qualify`; tìm cột ID lấy từ bảng join phía xa thay vì bảng gần. Chạy model với dữ liệu giả 2 tài khoản, một campaign trùng dòng, một ad có campaign thiếu metadata | Theo L01, L04 của `etl-facebook-ads`: thêm `stg_campaign_metadata`, `stg_ad_metadata` gộp mọi tài khoản, ép `string`, `qualify row_number()` giữ một dòng mỗi `department`, `account`, `advertiser_id` và ID (thêm cho cả ad metadata để chặn nhân đôi `spend`); `int_*` join theo các khoá đó; mart ad lấy `ad.campaign_id`. Raw, cột và grain mart không đổi. Phần `ad_creative` để lượt creative. Kiểm thử: render model, chạy trên DuckDB với dữ liệu giả, so với bản cũ |
| L04 | Chưa phát hành | **Image có thể tự đổi phiên bản thư viện** (D7). `base.in` không ghim phiên bản, `Dockerfile` chạy `pip-compile` mỗi lần build: image lấy bản mới nhất vào ngày build, có thể lên dbt 2.x hoặc pandas đổi hành vi mà không ai sửa code; thiếu `requests` dù 5 file extract import trực tiếp (chỉ có nhờ thư viện khác cài kèm) và thiếu `dbt-core` | Mở `requirements/*.in` và `Dockerfile`: thư viện không có `==`, không có file khoá được commit; so `import` thư viện ngoài trong code với `*.in` | Theo L10, T11 của `etl-facebook-ads`: ghim `==` đúng các bản bên đó (đã chạy production), thêm `requests==2.34.2` và `dbt-core==1.11.11`, không có `facebook-business`. Không commit `base.txt`, không đổi `Dockerfile`. Kiểm thử: `pip-compile` trên Python 3.13 (như image) giải được 101 gói, đúng các bản đã ghim. Thư viện kéo theo vẫn có thể đổi bản trong khoảng cho phép |
| L05 | Chưa phát hành | **Build context chép cả `venv/`, `.git/` vào image** (D8). `Dockerfile` có `COPY . .` mà không có `.dockerignore`: `docker build` trên máy chép `venv/` (khoảng 20.000 file), `.git/`, `__pycache__`, `dbt/target`, `dbt/logs`, `requirements/base.txt` và mọi file bí mật bị gitignore (nếu có) | `Dockerfile` có `COPY . .` mà không có `.dockerignore`; `git status --ignored` liệt kê file bị gitignore trong thư mục repo | Chép nguyên `.dockerignore` của `etl-facebook-ads` (L12 bên đó). Kiểm thử: build image `busybox` thử với `COPY . .`, build context còn 54 file, không có `venv/`, `.git/`, cache, `dbt/target`, `dbt/logs`, `base.txt`; vẫn đủ `main.py`, `dags/`, `etl/`, `backfill/`, `plugins/`, `requirements/base.in`, `dbt/` gồm models và cấu hình. Không đổi `Dockerfile` |
| L06 | Chưa phát hành | **Insights có thể chỉ lấy trang đầu mà không báo lỗi** (D11). Phân trang dừng khi trang trả về ít hơn `page_size=1000` dòng. Nếu API giới hạn `page_size` thấp hơn 1000 (chưa kiểm chứng) thì trang đầu luôn ít hơn 1000 dòng, extract dừng ngay, các trang sau bị bỏ, raw và mart thiếu số. Phụ: ngày có đúng 1000 dòng tốn thêm một lượt gọi trang rỗng | Trong extract có phân trang, tìm điều kiện dừng `len(batch) < page_size` mà không đọc `page_info` / `total_page` / `has_more` của response. Giả lập API trả ít dòng hơn `page_size` yêu cầu mỗi trang | `extract_campaign_insights.py`, `extract_ad_insights.py` dừng theo `data.page_info.total_page` như `extract_ad_creative`; dừng khi trang rỗng; thiếu `page_info` thì giữ cách cũ. Kiểm thử với response giả: API giới hạn 500 dòng mỗi trang, 1200 dòng thì bản cũ lấy 500, bản mới lấy đủ 1200; 2500 dòng, 0 dòng, thiếu `page_info`, `total_page` dạng chuỗi đều đúng; DataFrame và payload khi không bị giới hạn giống bản cũ. Test L01, L02 vẫn đạt |
| L07 | Chưa phát hành | **Response lạ làm DAG con dừng mà không retry** (V3). Các đoạn đọc response nằm ngoài `try` nên lỗi không được gắn cờ `retryable`: (1) body là JSON hợp lệ nhưng không phải object (vd. `[1, 2]`) làm `data.get` lỗi `AttributeError` ở cả 7 chỗ gọi API; (2) `extract_ad_creative` đọc `data.get("data", {}).get("page_info")` lỗi khi `"data": null`, và lỗi `TypeError` khi `"list": null`; (3) `advertiser/info` đọc `data["data"]["list"][0]` lỗi `TypeError` / `IndexError` khi `data` null hoặc danh sách rỗng, làm dừng cả lượt metadata; (4) metadata từng ID lỗi `TypeError` khi `"list": null` | Tìm `data["..."]` và `.get("...", {}).get(` đọc response ngoài `try`; tìm `.get("list", [])` (không chặn được `null`); giả lập body `[1, 2]`, `"data": null`, `"list": null`, danh sách rỗng | 5 file extract: kiểm tra `isinstance(data, dict)` ngay sau `resp.json()` trong `try`, không phải object thì báo `JSONDecodeError` để đi nhánh retry sẵn có (insights, creative: `retryable = True`; metadata: ID vào `failed_*_ids`); đọc `data` / `list` / `page_info` / `total_page` bằng `or {}`, `or []`, `or 1`; `advertiser/info` rỗng thì `advertiser_name` để trống kèm ⚠️. Kiểm thử với response giả: bản cũ lỗi không gắn cờ ở 12 tình huống, bản mới đều retry hoặc chạy tiếp; response bình thường cho DataFrame và payload giống bản cũ |
| L08 | Chưa phát hành | **Mart ad gần như không có ảnh bìa và DAG ad có thể dừng vì creative** (D3, phần creative của D4). (1) `extract_ad_creative` lấy cả thư viện video (`file/video/ad/search/`) rồi mart ghép theo `video_id`, nhưng ad của tài khoản đều là Spark Ads (bài TikTok) có `video_id` rỗng: 705/707 ad không bao giờ có `video_cover_url`; (2) thư viện rỗng thì `pd.concat([])` lỗi, DAG ad dừng trước campaign metadata và dbt; (3) creative join bảng raw của tài khoản đang chạy (`var('department')`, `var('account')`) nên tài khoản khác thiếu ảnh; (4) cả lượt creative retry chung, một lỗi làm mất mọi dòng | So khoá join ảnh bìa với field thật của ad (Postman `ad/get/` xem `video_id`, `tiktok_item_id`, `identity_type`); tìm extract creative lấy cả thư viện thay vì theo ID của ad; tìm `pd.concat(` không kiểm tra danh sách rỗng; tìm bảng raw join bằng `var('account')` | `extract_ad_metadata` lấy thêm `identity_type`, `identity_id`, `tiktok_item_id`; `extract_ad_creative` viết lại theo ad: `identity/get/` 1 lần lấy `identity_authorized_bc_id`, `identity/video/info/` từng bài (query string, bài trùng gọi một lần) lấy `poster_url`; trả ID lỗi tạm thời qua `df.attrs` như L02; bài lỗi vĩnh viễn, ad không có bài thì ⚠️ bỏ qua. Raw `ad_creative` đổi grain sang ad, khoá `advertiser_id`, `ad_id`; DAG retry chỉ ad lỗi, creative rỗng thì ⚠️ đi tiếp; thêm `stg_ad_creative` gộp mọi tài khoản theo khuôn `etl-facebook-ads`, `int_ad_insights` join theo `ad_id`, `video_id` lấy từ ad metadata. Cột mart giữ nguyên. Phải xoá bảng raw `ad_creative`, `ad_metadata` cũ trước khi chạy (schema đổi). Kiểm thử: 35 tình huống extract với response giả, 6 tình huống DAG, DuckDB cho `int_ad_insights` (2 tài khoản), `dbt parse`; chạy thử chỉ đọc với API thật 15/15 ad có ảnh |
| L09 | Chưa phát hành | **`result` cấp ad mất nhãn** (phát hiện khi làm L08). Mart gắn nhãn `result` cấp ad bằng `optimization_event` của `ad/get/`, nhưng field này chỉ là sự kiện chuyển đổi: rỗng với mục tiêu `REACH`, `FOLLOWERS` và với mọi ad Smart+. Ngày 2026-12-16: 351/707 ad rỗng (274 Smart+, 78 Manual), không biết `result` là loại kết quả gì | Đếm giá trị rỗng của cột nhãn `result` theo loại campaign; so với `optimization_goal` của `adgroup/get/` | `extract_ad_metadata` gọi `adgroup/get/` theo lô 100 ID lấy `optimization_goal` (adgroup nào cũng có, kể cả Smart+); lô lỗi tạm thời thì ad của lô đó sang lần sau, lỗi vĩnh viễn thì để trống kèm ⚠️. Thêm cột `optimization_goal` vào ad metadata, `stg_ad_metadata`, `int_ad_insights`, mart ad; giữ `optimization_event`. Thêm cột mart là thay đổi tính năng. Kiểm thử: lô 250 adgroup chia 3 lần gọi, lỗi tạm thời, 429, lỗi vĩnh viễn, token hết hạn; cột cũ giống bản trước |
| L10 | Chưa phát hành | **`result_type` cấp campaign sai** (D9). Campaign metadata lấy field `objective` của `campaign/get/`, field cũ luôn trả `LANDING_PAGE` (125/125 campaign ngày 2026-12-16), trong khi campaign thật là `VIDEO_VIEWS`, `REACH`, `TRAFFIC`: dashboard hiển thị mọi campaign là landing page | So giá trị field mục tiêu của API với Ads Manager; `select distinct` cột nhãn trên bảng metadata thấy chỉ một giá trị | `campaign/get/` lấy `objective_type`; raw đổi cột `result_type` thành `objective_type` (transform bỏ `rename`). Thêm `optimization_goal` cho campaign: `adgroup/get/` theo lô 100 campaign, phân trang; lô lỗi tạm thời thì campaign của lô sang lần sau, 429 thì hoãn mọi lô còn lại, lỗi vĩnh viễn thì để trống kèm ⚠️, campaign nhiều goal thì để trống kèm ⚠️. Kiểm thử: 23 tình huống response giả; API thật 16/16 campaign có `objective_type`, `optimization_goal` |
| L11 | Chưa phát hành | **`result` cấp campaign luôn bằng 0** (D14). Báo cáo `AUCTION_CAMPAIGN` trả `result`, `cost_per_result`, `result_rate`, `real_time_result` bằng 0 cho mọi campaign, nên mart campaign không có số kết quả | So tổng `result` cấp campaign với tổng cấp ad theo campaign × ngày | `extract_campaign_insights` gọi thêm báo cáo `AUCTION_ADGROUP` (metrics `result`, `campaign_id`), phân trang, cộng `result` theo campaign × ngày rồi ghi đè `result`; campaign không có adgroup thì 0; lỗi gắn cờ như lời gọi chính. Các metric khác không đổi. Kiểm thử: 18 tình huống response giả; API thật 16/16 campaign khớp tổng cấp ad |
| L12 | Chưa phát hành | **`result` REACH không cộng được và mart thiếu metric mua, nhắn tin.** (1) `result` của mục tiêu `REACH` là reach đã khử trùng: cộng qua ngày hoặc qua ad ra số sai; (2) mart ad không có `result_type`, mart campaign không có `optimization_goal`; (3) 4 metric mua, nhắn tin chỉ có ở raw | Tìm metric khử trùng (reach) bị `sum` ở dashboard; so cột raw và mart | `int_*` dùng `case`: `optimization_goal = 'REACH'` thì `result` = `impressions`, `result_type` = `IMPRESSIONS`, còn lại `result_type` = `optimization_goal`. Thêm `result_type` vào mart ad, `optimization_goal` vào mart campaign; 4 metric lên `stg` (ép `INT64`), `int`, mart; `complete_payment` chỉ ở raw (người dùng chốt). Thêm cột mart là thay đổi tính năng; phải xoá dataset raw và mart rồi backfill (schema đổi). Kiểm thử: DuckDB 9 tình huống cho `int_*` và mart, `dbt parse` |
| L13 | Chưa phát hành | **`ad_name` không phải tên ad trên Ads Manager.** Với ad Upgraded Smart+, `ad/get/` trả tên creative TikTok tự ghép (caption bài TikTok + `_` + tên ad Smart+), còn Ads Manager hiển thị tên ad Smart+ (`smart_plus/ad/get/`, chỉ đọc query string). Ngày 2026-12-16: 39/39 ad có chi tiêu là Smart+, 0/39 `ad_name` khớp Ads Manager; 31/39 tên ad Smart+ là dãy số trùng `tiktok_item_id` (ad không được đặt tên) | So `ad_name` của API với Ads Manager theo loại campaign; với Smart+ so `ad/get/` với `smart_plus/ad/get/` | `extract_ad_metadata` lấy thêm `smart_plus_ad_id` (không lên DataFrame), gọi `smart_plus/ad/get/` bằng query string theo lô 100 rồi ghi `ad_name` cho ad Smart+; ad không phải Smart+ giữ tên của `ad/get/`. Lô lỗi tạm thời thì ad của lô sang lần sau, 429 hoãn mọi lô còn lại, lỗi vĩnh viễn hoặc tên rỗng thì `ad_name` để trống kèm ⚠️ (không dùng tên tự ghép), token hết hạn thì dừng. `ad_name` bỏ khỏi `required_cols` của transform; `stg_ad_metadata` `qualify` theo `operation_status, adgroup_id`. Cột mart không đổi, chỉ đổi giá trị. Đã cân nhắc bỏ hẳn `ad_name`, người dùng chốt giữ vì cần tên ad. Kiểm thử: 20 tình huống response giả, `dbt parse`; API thật 39/39 ad có tên Smart+ |
| L14 | Chưa phát hành | **Kiểu `spend` có thể lệch giữa các bảng tháng và mart không có đơn vị tiền** (D10). Transform chỉ `to_numeric(...).fillna(0)`: một ngày có giá trị lẻ hoặc `-` (vd. `onsite_shopping`) thì cột thành `float64`, plugin suy schema theo ngày đầu tạo bảng tháng nên kiểu có thể lệch giữa các tháng; `spend` `INT64` không giữ được phần lẻ nếu sau này có tài khoản USD, và mart không ghi đơn vị tiền | So kiểu cột metric giữa các bảng raw cùng loại (`INFORMATION_SCHEMA.COLUMNS`); tìm transform không ép kiểu cố định sau `to_numeric`; tìm mart có tiền mà không có cột đơn vị | Hai file `transform_*_insights.py` ép `spend` thành `float64`, metric đếm thành `int64` (làm tròn); `stg_*_insights` `cast(spend as float64)`. `extract_*_metadata` lấy `currency` từ `advertiser/info/` sẵn có (không thêm lời gọi), ghi vào `campaign_metadata`, `ad_metadata`; `stg_*_metadata`, `int_*`, cả hai mart thêm `currency` cạnh `spend`. Đổi kiểu `spend` mart sang `FLOAT64` và thêm cột là thay đổi data contract (người dùng duyệt). Kiểm thử: chạy trọn 2 DAG với API giả 14/14; API thật `spend` `float64`, metric đếm `int64`, `currency` `VND`, tổng `spend` campaign = ad |
| L15 | Chưa phát hành | **Raw vẫn giữ reach của campaign REACH** (sửa lại cách làm của L12). L12 để raw giữ `result` của TikTok (reach đã khử trùng theo cách không công bố) và chỉ đổi sang `impressions` ở `int_*` theo `optimization_goal` của metadata: raw có số dễ hiểu nhầm, và nhãn phụ thuộc metadata (thiếu metadata thì mất nhãn) | Tìm metric khử trùng (reach) còn nằm trong raw hoặc chỉ được thay ở tầng báo cáo; kiểm tra quy tắc đổi `result` có phụ thuộc bảng metadata không | Theo `etl-facebook-ads` (đổi ở transform): extract insights campaign và ad thêm thuộc tính `objective_type` vào `metrics` của báo cáo sẵn có (không thêm lời gọi; báo cáo không nhận `optimization_goal`); transform ghi `result = impressions` cho dòng `objective_type = REACH`, giữ cột `objective_type` trong raw. `stg_*_insights` thêm `objective_type`; `int_*` bỏ phép thay `result`, gắn `result_type` = `IMPRESSIONS` theo `objective_type` của insights. Cột và giá trị mart như L12. Raw insights thêm cột nên phải xoá dataset rồi backfill. Kiểm thử: chạy trọn 2 DAG với API giả và DuckDB 19/19; API thật 3 ngày (2026-12-14 → 16): 15/15 campaign REACH có `result = impressions` và goal `REACH`, 0 campaign goal REACH mà objective khác, 56/56 dòng ad REACH đúng |
| L16 | Chưa phát hành | **Ad có bài hết ủy quyền Spark Ads mất ảnh bìa.** `identity/video/info/` trả `40000` ("Unable to fetch a valid item") khi ủy quyền bài `AUTH_CODE` đã hết hạn, dù bài vẫn còn và identity vẫn nằm trong `identity/get/`; code bỏ qua bài nên ad không có `video_cover_url`. Ngày 2026-12-17: 2/58 bài của `last3days` (hết hạn 2026-12-03 và 2026-12-13), một ad trong đó có chi tiêu khoảng 1,29 triệu VND trong 30 ngày | Lọc log creative theo `error code 40000`; với bài lỗi, gọi `identity/video/get/` của identity xem `auth_info.auth_end_time` và bài có còn trong danh sách không | `extract_ad_creative`: bài báo `40000` được gom lại; sau vòng chính, mỗi identity gọi `identity/video/get/` một lượt (query string, `BC_AUTH_TT` kèm `identity_authorized_bc_id`), phân trang theo `cursor` tối đa 30 trang, dừng khi tìm đủ bài, lấy `video_info.poster_url`. Lỗi tạm thời thì bài chưa tìm thấy sang lần sau (429 hoặc 3 identity lỗi thì hoãn mọi identity còn lại); lỗi vĩnh viễn, bài không có trong danh sách hoặc `poster_url` rỗng thì bỏ qua kèm ⚠️; token hết hạn thì dừng. Mã lỗi khác `40000` giữ cách cũ. Raw và mart không đổi cột. Chưa kiểm chứng: bài `BC_AUTH_TT` hết ủy quyền, ủy quyền hết hạn lâu, và TikTok không cam kết hành vi này. Kiểm thử: 20 tình huống response giả; API thật (chỉ đọc) 66/66 ad có ảnh (trước 64/66), ảnh dự phòng tải được HTTP 200, link hết hạn khoảng 24 giờ như đường chính |

## Sửa trình bày và chính tả (không đổi logic)

| Mã | Version | Nội dung | Cách phát hiện ở ETL khác |
|---|---|---|---|
| T01 | Chưa phát hành | Chép nguyên `plugins/google_bigquery.py` từ `etl-facebook-ads` (gồm T01, T03, T05, T10 bên đó: đổi `internalGoogleBigqueryLoader` thành `InternalGoogleBigqueryLoader`, `parents[1]`, `except ValueError:`, `from e`, chính tả log); đổi import, lời gọi và docstring ở 5 file `etl/load_*.py` theo tên lớp mới. Tham số truyền vào loader không đổi | So hash `plugins/google_bigquery.py` giữa các repo; tìm `internalGoogleBigqueryLoader` sau khi chép plugin mới |
| T02 | Chưa phát hành | Bỏ 256 dòng có khoảng trắng cuối dòng ở 27 file `.py`, `.sql` (V11); căn `)` thẳng lề dòng mở ở 12 chỗ (`backfill/*`, `load_*`, `transform_*`, `_ad_creative_direction`); bỏ dòng trống trước `)`; thêm dấu phẩy cuối ở danh sách, tham số nhiều dòng. Chứng minh: AST mọi file `.py` giống bản trước, chỉ khác một dấu cách cuối dòng trong docstring | Đối chiếu mục Cách dòng, Thụt lề của Phần 1; `grep -c "[[:space:]]$"`; so dòng `)` với dòng mở; dấu phẩy sau comprehension (`for x in [...]`) là lỗi cú pháp, không thêm |
| T03 | Chưa phát hành | Sửa `parents[...]` ở 19 file (V4): `[0]` cho `main.py`, `[1]` cho `etl/`, `dags/`, `dbt/run.py`; trước đó chạy riêng file `load_*`, `dags/*` từ thư mục khác báo `ModuleNotFoundError`. Thêm `from e` cho 15 lệnh `raise` trong `except` ở `main.py` và 3 file backfill (V5), đổi `except ValueError:` thành `except ValueError as e:`; sửa câu `due to.` thành `due to {e}.`. Thêm `df = df.copy()` ở 2 file transform insights (V7). Chứng minh: lỗi Secret Manager giả có `__cause__` là lỗi gốc; DataFrame đầu vào không bị sửa, kết quả transform giống bản cũ | Tìm `parents[` và chạy riêng từng file từ thư mục khác; tìm `raise` trong `except` không có `from e` bằng AST; tìm `due to."`; tìm file `transform_*` không có `df.copy()` |
| T04 | Chưa phát hành | Khối `except` insights ở 2 file `_dags_*_insights.py` (V6): chuyển ⚠️ xuống sau 2 lệnh `raise`, bỏ chữ `retryable error` in cả khi lỗi không retry; đổi `extraction` thành `processing`, ghi `advertiser_id`. Thêm `-> None` cho 8 hàm, viết lại docstring 22 hàm đúng 5 ý 3–6 từ theo code hiện tại, `Returns:` theo khuôn Phần 1 (V8). Sửa câu log (V9): ❌ cho MODE sai, `Initializing`, `Trigger to` thay `Triggering to`, log transform campaign ghi `ad insights`, log transform ad metadata ghi `campaign metadata`, docstring `adset`; `dbt/run.py` tách lỗi mã trả về ra khỏi `try` để không bị bọc thành `Unexpected error`. Chứng minh: AST bỏ qua chuỗi chỉ đổi ở 3 file trên; DAG giả lập lỗi không retry, retry một lần, retry hết lượt cho cùng số lần gọi, thời gian chờ, số lần load như bản cũ | Trong DAG, tìm `print` nằm trước `raise` trong cùng `except`; tìm `def` không có `->`; đếm từ mỗi principle; tìm `Triggering to`, `Initialize .*\.\.\.`, `Unexpected error`; kiểm tra `raise` nằm trong `try` có `except Exception` bọc lại |
| T05 | Chưa phát hành | Viết lại `README.md` và 7 file `docs/` theo code hiện tại (V12), dạng tài liệu kỹ thuật cho kỹ sư: bỏ mô tả sai (`has_more`, `data_level = advertiser \| campaign \| adgroup \| ad`, "initializes API client", `spend` `INT64`, `internalGoogleBigqueryLoader`, `secret_advertiser_name`, `--select tag:campaign`, tên repo `pipeline_recon_ads`, nhánh mẫu `current_branch`); thêm bảng endpoint, cách gửi tham số (JSON body / query string), bảng lỗi, luồng DAG và retry, schema raw và mart, quy tắc REACH, cách đọc mart, quyền app TikTok và IAM. Không đổi code | So từng câu trong `docs/`, README với code: tên hàm, endpoint, khoá, kiểu cột, selector dbt, tên secret, tên nhánh |

## Đã xem xét, không sửa

| Mã | Nội dung | Lý do giữ nguyên |
|---|---|---|
| K01 | Hai DAG con chạy song song và cùng lấy, cùng UPSERT `campaign_metadata` | Chủ ý như `etl-facebook-ads`: song song để số liệu campaign và ad sát nhau nhất. Dòng trùng cần khử ở dbt, ghi nợ riêng ở mục 9 |
| K02 | UPSERT = DELETE theo khoá rồi `WRITE_APPEND`, không trong một transaction | Chủ ý như `etl-facebook-ads`: `today` và `last3days` chạy lại thường xuyên nên tự bù số thiếu; plugin dùng chung giữa các repo |
| K03 | `required_cols` trong `transform_ad_insights.py`, `transform_campaign_insights.py` chỉ có `stat_time_day` | Chủ ý như `etl-facebook-ads` (K01 bên đó): chỉ bắt buộc cột ngày; bắt buộc thêm metric có thể làm job dừng oan |
| K04 | `dbt/profiles.yml` ghi cố định GCP project, không đọc env `PROJECT` | Chủ ý: repo chỉ phục vụ một project với naming convention thiết kế riêng. Đọc từ env là lựa chọn tốt, sẽ đề xuất riêng sau |
| K05 | Raw thiếu ngày đầu vận hành: cấp ad không có `ad_m082026`, `ad_m092026`, thiếu 2026-07-25 → 2026-10-20; cả hai cấp thiếu 2026-07-01, 2026-11-01; bảng tháng cấp campaign được tạo muộn | Người dùng xác nhận do deploy repo muộn, không phải lỗi pipeline. Không cần sửa code; rà soát sau không ghi lại thành nợ |
| K06 | Tập mã lỗi TikTok: `40100`, `40101` là token hết hạn; `40102`, `50000`, `50001` là retryable | Chưa có bằng chứng rõ về nghĩa thật (tài liệu chính thức không đọc được, nguồn bên thứ ba mâu thuẫn về `40100`); người dùng chốt giữ nguyên cho tới khi kiểm chứng được |
| K07 | Làm mới `video_cover_url` mỗi lần chạy cho mọi ad có insights trong 14 ngày gần nhất, không phụ thuộc MODE | Người dùng chốt không làm: metadata và creative được cập nhật theo ad có insights trong khoảng ngày của lần chạy (`today`, `last3days`), cần giữ đồng bộ quy định fetch; làm mới cả khoảng dài mỗi ngày làm số lượt gọi API quá lớn. Ảnh lâu dài để phương án GCS ở mục 11 |

---

# THAM CHIẾU TỪ `etl-facebook-ads`

- **Chỉ dùng làm danh sách kiểm tra** khi rà soát repo này; giữ nguyên nội dung gốc, không ghi thêm dòng mới vào đây.
- Mã L / T / K dưới đây thuộc `etl-facebook-ads`, mốc `v2.0.4` của repo đó; tên file, field và mã lỗi là của Facebook.

### Sửa logic

| Mã | Version | Lỗi và hậu quả | Cách phát hiện ở ETL khác | Cách đã sửa |
|---|---|---|---|---|
| L01 | Chưa phát hành | Mart dùng chung cho mọi tài khoản, dựng lại toàn bộ mỗi lần chạy, nhưng chỉ join metadata của tài khoản đang chạy. Tài khoản khác mất tên, trạng thái, phân loại (NULL / ❓); `spend` vẫn đúng | Trong `dbt/models`, tìm `var('account')` hoặc `var('department')` ở bảng được join, trong khi `stg` gộp bằng `LIKE` và mart có tên `all_all`. Trên BigQuery: mart có nhiều `account` nhưng chỉ một tài khoản có tên | Thêm `stg_campaign_metadata`, `stg_adset_metadata`, `stg_ad_metadata`, `stg_ad_creative` gộp mọi tài khoản; `int_*` join theo `department`, `account`, `account_id` và ID đối tượng |
| L02 | Chưa phát hành | Chiến dịch REACH chủ ý lấy impressions làm `result`, nhưng cấp ad gắn `result_type` là `reach` còn cấp campaign gắn `impressions`. Người đọc mart cấp ad hiểu nhầm là số người tiếp cận | Trong các file `transform_*_insights.py`, so nhánh `mapped_action in {"reach", "impressions"}`: giá trị lấy từ `impressions` thì `rtype` cũng phải là `impressions` | `transform_ad_insights.py` gắn cố định `impressions`. Dữ liệu cũ giữ nhãn `reach` cho tới khi backfill |
| L03 | Chưa phát hành | Mục tiêu THRUPLAY lấy `video_view` (xem từ 3 giây) làm `result`, thường cao hơn ThruPlay thật (xem hết hoặc ít nhất 15 giây), làm chi phí trên mỗi kết quả thấp giả | Tìm `"THRUPLAY": "video_view"` trong `transform_*_insights.py`, và kiểm tra `fields` của extract insights có `video_thruplay_watched_actions` không | Extract lấy thêm `video_thruplay_watched_actions`; transform lấy `result` từ field này, gắn `result_type` là `thruplay`, thiếu field thì `result` bằng 0; bỏ cột thô trước khi load. Dữ liệu cũ giữ `video_view` cho tới khi backfill |
| L04 | Chưa phát hành | Hai DAG con chạy song song cùng UPSERT `campaign_metadata`, có thể để lại hai dòng cho một campaign. dbt join làm **nhân đôi `spend`** ở cả hai mart | Tìm bảng metadata được nhiều DAG con chạy song song (`ThreadPoolExecutor`) cùng ghi. Trên BigQuery: nhóm bảng metadata theo khoá UPSERT, tìm nhóm có nhiều hơn một dòng | Giữ nguyên DAG; `stg_campaign_metadata` dùng `qualify row_number()` chỉ giữ một dòng cho mỗi `department`, `account`, `account_id`, `campaign_id`. Raw không đổi |
| L05 | Chưa phát hành | API bỏ hẳn field `actions` khi quảng cáo chưa có tương tác. Cả ngày không dòng nào có thì DataFrame thiếu cột, transform lỗi `Length of values`, DAG con dừng trước metadata và dbt. Dễ gặp ở `today` lúc sáng sớm hoặc tài khoản nhỏ | Tìm `df.get("...", [])` được lặp rồi gán lại thành cột; chạy thử transform với DataFrame thiếu cột API có thể không trả về | `transform_ad_insights.py`, `transform_campaign_insights.py` tạo cột `actions` bằng `None` khi thiếu, vòng lặp sẵn có đổi thành list rỗng |
| L06 | Chưa phát hành | **Lộ `access_token` ra log:** SDK đặt token trong URL, lỗi kết nối in `{e}` kèm URL; `raise ... from e` khiến traceback in lại lỗi gốc, kể cả lỗi 190 có token trong message. Lỗi mạng còn bị coi là không retry | Trong các file extract, tìm `{e}` và `from e`; kiểm tra token có nằm trong URL hoặc params không. Trong log cũ, tìm `access_token=` và `Malformed access token` | 6 file extract: không in `{e}`, dùng `raise error from None`, chỉ in loại lỗi hoặc status, mã và message đã che token; thêm nhánh `RequestException` với `retryable = True` |
| L07 | Chưa phát hành | Metadata không bao giờ retry: DAG đọc `failed_*_ids` / `retryable` từ DataFrame, nhưng extract `raise` ngay. Một ID lỗi làm mất các ID đã lấy và DAG con dừng trước dbt, mart giữ số cũ | Trong DAG, tìm `getattr(df` đọc `failed_*_ids` hoặc `retryable`, rồi kiểm tra extract có thật sự trả về không; tìm vòng lặp gọi API từng ID mà `raise` ngay ở ID lỗi đầu tiên | 4 file extract metadata / creative giữ ID đã lấy, trả ID lỗi tạm thời qua `df.attrs`, bỏ qua ID lỗi vĩnh viễn; DAG đọc `df.attrs` và dừng khi không lấy được ID nào. Response hỏng, vd. trang lỗi HTML (SDK báo `TypeError` hoặc `FacebookBadObjectError`), cũng được retry |
| L08 | Chưa phát hành | Bảng quy đổi thiếu `CONVERSATIONS`, mục tiêu tin nhắn hiện hành. `result` của chiến dịch tin nhắn thành 0 (`unknown`) hoặc lấy nhầm số lead; `messaging_conversations_started` vẫn đúng | So `_MAPPING_GOAL_ACTION` với `AdSet.OptimizationGoal` của SDK đang dùng. Trên BigQuery: tìm dòng có `messaging_conversations_started > 0` mà `result_type` là `unknown` hoặc lead | Thêm `CONVERSATIONS` quy về `onsite_conversion.messaging_conversation_started_7d` ở hai file `transform_*_insights.py`. Dữ liệu cũ sai cho tới khi backfill |
| L09 | Chưa phát hành | Facebook trả trang lỗi HTML lúc trục trặc tạm thời: SDK coi là gọi thành công rồi lỗi khi đọc nội dung, code xếp vào lỗi không retry. DAG con dừng trước metadata và dbt, mart giữ số cũ. Bổ sung cho L07 | Trong các file extract, kiểm tra nhánh retry có bắt lỗi response không phải JSON không; giả lập response HTML với HTTP 200 và 503 | `extract_ad_insights.py`, `extract_campaign_insights.py` thêm `FacebookBadObjectError`, `TypeError` vào nhánh lỗi kết nối, `retryable = True` |
| L10 | Chưa phát hành | `base.in` không ghim phiên bản, `Dockerfile` chạy `pip-compile` mỗi lần build: image lấy bản mới nhất vào ngày build, có thể tự đổi phiên bản API Facebook (SDK) hoặc lên dbt 2.x (`pip-compile` đã thử kéo dbt 2.0.15) | Mở `requirements/*.in` và `Dockerfile`: thư viện không có `==` và không có file khoá được commit | Ghim `==` 13 thư viện trực tiếp và thêm `dbt-core==1.11.11`, theo đúng bản trong `base.txt` đã kiểm thử; không commit `base.txt`. Thư viện kéo theo vẫn có thể đổi bản trong khoảng cho phép |
| L11 | Chưa phát hành | `transform_campaign_insights.py` ghi `None` khi không khớp mục tiêu nên cả cột `result` thành số thực, còn cấp ad là số nguyên. Plugin suy schema từ ngày đầu tạo bảng tháng, nên `result` raw campaign lúc `INT64` lúc `FLOAT64`, và kiểu `result` ở mart campaign đổi theo thời gian. Giá trị không sai | So kiểu cột metric giữa các bảng raw cùng loại (`INFORMATION_SCHEMA.COLUMNS`); trong transform tìm `append(value)` mà không thay `None` bằng 0 | Transform campaign ghi `0` / `unknown` ngay như cấp ad; `stg_campaign_insights`, `stg_ad_insights` ép `cast(result as int64)` để mart luôn là `INT64`. Kiểu `result` ở mart campaign có thể đổi từ `FLOAT64` sang `INT64` |
| L12 | Chưa phát hành | `Dockerfile` chạy `COPY . .` mà không có `.dockerignore`: build bằng `docker build` trên máy chép cả `venv/`, `.git/`, `__pycache__`, `dbt/target`, `requirements/base.txt` và mọi file bí mật bị gitignore (nếu có) vào image. Build context 27.061 mục, image to và có thể chứa bí mật | `Dockerfile` có `COPY . .` mà không có `.dockerignore`; liệt kê file bị gitignore nằm trong thư mục repo trên máy (`git status --ignored`) | Thêm `.dockerignore` dùng chung với `etl_google_ads`. Build context còn 80 mục, vẫn đủ code, `requirements/base.in`, `dbt/` gồm models. Không đổi `Dockerfile` |

### Sửa trình bày và chính tả (không đổi logic)

| Mã | Version | Nội dung | Cách phát hiện ở ETL khác |
|---|---|---|---|
| T01 | Chưa phát hành | Cách dòng, khoảng trắng thừa, dấu phẩy cuối, thụt lề, nhóm import, docstring 5 ý ngắn gọn | Đối chiếu mục Văn phong code Python ở Phần 1 |
| T02 | Chưa phát hành | Chính tả, câu log, emoji sai trong code và `docs/` | Tìm `extractio `, `Successfull `, `form CLI`, `Writer data`, `🔁`, `due to."` |
| T03 | Chưa phát hành | Đổi `internalGoogleBigqueryLoader` thành `InternalGoogleBigqueryLoader`; `{str(e)}` thành `{e}` | Tìm `class internal`, `{str(e)}` |
| T04 | Chưa phát hành | Thêm `from e` cho 15 chỗ `raise` trong `except` ở `main.py` và 3 file backfill, để traceback ghi rõ lỗi gốc | Trong `main.py` và `backfill/`, tìm `raise` nằm trong `except` mà không kết thúc bằng `from e`. Riêng extract có token trong URL thì dùng `from None` (xem L06) |
| T05 | Chưa phát hành | Sửa cấp `parents[...]` ở 22 file để `ROOT_FOLDER_LOCATION` trỏ đúng thư mục gốc repo. Trước đó chạy riêng một file báo `ModuleNotFoundError`; chạy từ `main.py` không bị ảnh hưởng | Tìm `parents[`: file ở gốc phải là `[0]`, file trong thư mục con một cấp phải là `[1]` |
| T06 | Chưa phát hành | Thêm `df = df.copy()` ở `transform_ad_insights.py`, `transform_campaign_insights.py` để không sửa thẳng lên DataFrame của bên gọi | Trong các file `transform_*`, tìm file không có `df.copy()` |
| T07 | Chưa phát hành | Thêm `-> None` cho 8 hàm `main`, `backfill` (3 file), 3 hàm DAG, `dbt_facebook_ads`; viết lại principle docstring 2 từ ở 4 file transform thành 3 đến 5 từ; bỏ khoảng trắng căn thẳng hàng trước `=` ở `_dags_ad_insights.py` | Tìm `def` có `):` mà không có `->`; đếm số từ mỗi principle; tìm `[a-z_]  += ` |
| T08 | Chưa phát hành | Tách `fields` viết thẳng trong lời gọi `api_get` thành biến list ở 4 file extract metadata / creative (8 chỗ); field nằm trong vòng lặp ID được khai báo trước vòng lặp. Field gửi lên API không đổi | Tìm `fields=[` trong file extract |
| T09 | Chưa phát hành | Khối `except` insights ở 2 file `_dags_*_insights.py`: dòng ⚠️ in trước khi xét retry nên lỗi dừng job vẫn hiện ⚠️ và câu lỗi gốc bị in hai lần. Chuyển ⚠️ xuống sau 2 lệnh raise; đổi `extraction` thành `processing` vì khối bao cả transform và load; đồng bộ `non-retryable error`. Lỗi DAG vẫn ghi tài khoản và ngày, lỗi gốc vẫn hiện trong traceback | Trong DAG, tìm `print` nằm trước `raise` trong cùng `except`; kiểm tra câu lỗi có nêu đúng bước không |
| T10 | Chưa phát hành | Đổi `except:` trống thành `except ValueError:` trong `_infer_df_schema` của `plugins/google_bigquery.py` (thử đổi chuỗi có dấu chấm sang FLOAT64). Trước đó bắt cả `KeyboardInterrupt` và lỗi do bug; kiểu cột suy ra không đổi | Tìm `except:` |
| T11 | Chưa phát hành | Thêm `requests` vào `requirements/base.in`: 6 file extract import `requests.exceptions` trực tiếp (từ L06) nhưng chỉ có nhờ thư viện khác cài kèm. Không ghim phiên bản | So các `import` thư viện ngoài trong code với `requirements/*.in` |
| T12 | Chưa phát hành | Đồng bộ `docs/` với code: `dbt.md` sửa `select` thành `tag:campaign`; `auth.md` bỏ dòng lặp và tên repo cũ `pipeline_recon_ads`; `etl.md` sửa `level`, thêm `AdCreative`, sửa mô tả ép kiểu, bổ sung retry, bảo mật token, cách tính `result`, cluster và khoá `ad_creative`; `dags.md` thêm luồng chạy | So từng câu trong `docs/` với code; tìm tên repo khác và tham số không còn tồn tại |
| T13 | Chưa phát hành | Thêm nhóm `# MacOS metadata` chặn `.DS_Store` vào `.gitignore`. Chưa có `.DS_Store` nào bị git theo dõi | `git ls-files \| grep -i ds_store`; kiểm tra `.gitignore` có chặn `.DS_Store` không |

### Đã xem xét, không sửa

| Mã | Nội dung | Lý do giữ nguyên |
|---|---|---|
| K01 | `required_cols` trong `transform_ad_insights.py`, `transform_campaign_insights.py` chỉ có `date_start`, `date_stop` | Xem mục 8 của Phần 2. Bắt buộc thêm cột có thể làm job dừng oan, vd. ngày 0 impression, 0 spend nhưng vẫn có action do phân bổ chuyển đổi |

Lỗi đã phát hiện nhưng **chưa sửa** nằm ở mục 9 của Phần 2; khi rà soát ETL khác, kiểm tra cả các lỗi đó.
