import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import requests
import pandas as pd

def extract_ad_creative(
    access_token: str,
    advertiser_id: str,
) -> pd.DataFrame:
    """
    Extract TikTok Ads ad creative
    ---
    Principles:
        1. Request advertiser video library
        2. Flag retryable API errors
        3. Paginate until total_page reached
        4. Keep video cover and preview
        5. Return video records as DataFrame
    ---
    Returns:
        1. pandas.DataFrame:
            Flattened ad creative records
    """

    # Validate input
    headers = {
        "Access-Token": access_token,
        "Content-Type": "application/json",
    }

    timeout = (
        30,
        600,
    )

    video_url = "https://business-api.tiktok.com/open_api/v1.3/file/video/ad/search/"

    rows: list[dict] = []

    page = 1

    page_size = 100

    pagination_continue = True

    # Make TikTok Ads API call for ad creative
    print(
        "🔍 [EXTRACT] Extracting TikTok Ads ad creative for advertiser_id "
        f"{advertiser_id}..."
    )

    while pagination_continue:

        payload = {
            "advertiser_id": advertiser_id,
            "page_size": page_size,
            "page": page,
        }

        try:

            resp = requests.get(
                video_url,
                headers=headers,
                json=payload,
                timeout=timeout,
            )

            resp.raise_for_status()

            data = resp.json()

            if not isinstance(data, dict):

                raise requests.exceptions.JSONDecodeError(
                    "Response body is not a JSON object",
                    resp.text,
                    0,
                )

        # Retryable request error
        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
            requests.exceptions.ChunkedEncodingError,
            requests.exceptions.JSONDecodeError,
        ) as e:

            error = RuntimeError(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative for advertiser_id "
                f"{advertiser_id} due to request error "
                f"{type(e).__name__} then this request is eligible to retry."
            )

            error.retryable = True

            raise error from e

        except requests.exceptions.HTTPError as e:

            status = e.response.status_code if e.response is not None else None

        # Retryable HTTP request error
            if status is not None and (status >= 500 or status == 429):

                error = RuntimeError(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative for advertiser_id "
                    f"{advertiser_id} due to HTTP error "
                    f"{status} then this request is eligible to retry."
                )

                error.retryable = True

                raise error from e

        # Non-retryable HTTP request error
            error = RuntimeError(
                "❌ [EXTRACT] Failed to extract TikTok Ads ad creative for advertiser_id "
                f"{advertiser_id} due to HTTP error "
                f"{status} then this request is not eligible to retry."
            )

            error.retryable = False

            raise error from e

        # Unknown non-retryable error
        except Exception as e:

            error = RuntimeError(
                "❌ [EXTRACT] Failed to extract TikTok Ads ad creative for advertiser_id "
                f"{advertiser_id} due to "
                f"{e}."
            )

            error.retryable = False

            raise error from e

        code = data.get("code")

        message = data.get("message")

        if code != 0:

        # Expired token
            if code in {
                40100,
                40101,
            }:

                error = RuntimeError(
                    "❌ [EXTRACT] Failed to extract TikTok Ads ad creative for advertiser_id "
                    f"{advertiser_id} due to expired or invalid access token."
                )

                error.retryable = False

                raise error

        # Retryable API error
            if code in {
                40102,
                50000,
                50001,
            }:

                error = RuntimeError(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative for advertiser_id "
                    f"{advertiser_id} due to API error "
                    f"{message} with error code "
                    f"{code} then this request is eligible to retry."
                )

                error.retryable = True

                raise error

        # Non-retryable API error
            error = RuntimeError(
                "❌ [EXTRACT] Failed to extract TikTok Ads ad creative for advertiser_id "
                f"{advertiser_id} due to API error "
                f"{message} with error code "
                f"{code} then this request is not eligible to retry."
            )

            error.retryable = False

            raise error

        block = data.get("data") or {}

        batch = block.get("list") or []

        for record in batch:

            rows.append(
                {
                    "advertiser_id": advertiser_id,
                    "video_id": record.get("video_id"),
                    "video_cover_url": record.get("video_cover_url"),
                    "preview_url": record.get("preview_url"),
                    "create_time": record.get("create_time"),
                },
            )

        page_info = block.get("page_info") or {}

        total_page = page_info.get("total_page") or 1

        page += 1

        pagination_continue = page <= total_page

    df = pd.DataFrame(rows)

    print(
        "✅ [EXTRACT] Successfully extracted TikTok Ads ad creative with "
        f"{len(df)} row(s) for advertiser_id "
        f"{advertiser_id}."
    )

    return df