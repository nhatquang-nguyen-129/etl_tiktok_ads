import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import requests
import pandas as pd

def extract_campaign_insights(
    access_token: str,
    advertiser_id: str,
    start_date: str,
    end_date: str,
) -> pd.DataFrame:
    """
    Extract TikTok Ads campaign insights
    ---
    Principles:
        1. Request campaign report by page
        2. Request adgroup result by page
        3. Flag retryable API errors
        4. Sum adgroup result by campaign
        5. Flatten dimensions and metrics rows
    ---
    Returns:
        1. pandas.DataFrame:
            Flattened campaign insights records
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

    campaign_insights_url = "https://business-api.tiktok.com/open_api/v1.3/report/integrated/get/"

    dimensions = [
        "campaign_id",
        "stat_time_day",
    ]

    metrics = [
        "result",
        "spend",
        "impressions",
        "clicks",
        "engaged_view_15s",
        "purchase",
        "complete_payment",
        "onsite_total_purchase",
        "offline_shopping_events",
        "onsite_shopping",
        "messaging_total_conversation_tiktok_direct_message",
        "objective_type",
    ]

    payload = {
        "advertiser_id": advertiser_id,
        "report_type": "BASIC",
        "data_level": "AUCTION_CAMPAIGN",
        "dimensions": dimensions,
        "metrics": metrics,
        "start_date": start_date,
        "end_date": end_date,
        "page_size": 1000,
        "page": 1,
    }

    records = []

    # Make TikTok Ads API call for campaign insights
    print(
        "🔍 [EXTRACT] Extracting TikTok Ads campaign insights for advertiser_id "
        f"{advertiser_id} from "
        f"{start_date} to "
        f"{end_date}..."
    )

    while True:

        try:

            resp = requests.get(
                campaign_insights_url,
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
                "⚠️ [EXTRACT] Failed to extract TikTok Ads campaign insights for advertiser_id "
                f"{advertiser_id} from "
                f"{start_date} to "
                f"{end_date} due to request error "
                f"{type(e).__name__} then this request is eligible to retry."
            )

            error.retryable = True

            raise error from e

        except requests.exceptions.HTTPError as e:

            status = e.response.status_code if e.response is not None else None

        # Retryable HTTP request error
            if status is not None and (status >= 500 or status == 429):

                error = RuntimeError(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads campaign insights for advertiser_id "
                    f"{advertiser_id} from "
                    f"{start_date} to "
                    f"{end_date} due to HTTP error "
                    f"{status} then this request is eligible to retry."
                )

                error.retryable = True

                raise error from e

        # Non-retryable HTTP request error
            error = RuntimeError(
                "❌ [EXTRACT] Failed to extract TikTok Ads campaign insights for advertiser_id "
                f"{advertiser_id} from "
                f"{start_date} to "
                f"{end_date} due to HTTP error "
                f"{status} then this request is not eligible to retry."
            )

            error.retryable = False

            raise error from e

        # Unknown non-retryable error
        except Exception as e:

            error = RuntimeError(
                "❌ [EXTRACT] Failed to extract TikTok Ads campaign insights for advertiser_id "
                f"{advertiser_id} from "
                f"{start_date} to "
                f"{end_date} due to "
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
                    "❌ [EXTRACT] Failed to extract TikTok Ads campaign insights for advertiser_id "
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
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads campaign insights for advertiser_id "
                    f"{advertiser_id} from "
                    f"{start_date} to "
                    f"{end_date} due to API error "
                    f"{message} with error code "
                    f"{code} then this request is eligible to retry."
                )

                error.retryable = True

                raise error

        # Non-retryable API error
            error = RuntimeError(
                "❌ [EXTRACT] Failed to extract TikTok Ads campaign insights for advertiser_id "
                f"{advertiser_id} from "
                f"{start_date} to "
                f"{end_date} due to API error "
                f"{message} with error code "
                f"{code} then this request is not eligible to retry."
            )

            error.retryable = False

            raise error

        block = data.get("data") or {}

        batch = block.get("list") or []

        records.extend(batch)

        page_info = block.get("page_info") or {}

        total_page = page_info.get("total_page")

        # Stop pagination on empty page
        if not batch:

            break

        # Stop pagination by total_page from page_info
        if total_page is not None:

            if payload["page"] >= int(total_page):

                break

        # Stop pagination by page_size when page_info is missing
        elif len(batch) < payload["page_size"]:

            break

        payload["page"] += 1

    # Make TikTok Ads API call for adgroup result
    adgroup_payload = {
        "advertiser_id": advertiser_id,
        "report_type": "BASIC",
        "data_level": "AUCTION_ADGROUP",
        "dimensions": [
            "adgroup_id",
            "stat_time_day",
        ],
        "metrics": [
            "result",
            "campaign_id",
        ],
        "start_date": start_date,
        "end_date": end_date,
        "page_size": 1000,
        "page": 1,
    }

    adgroup_records = []

    print(
        "🔍 [EXTRACT] Extracting TikTok Ads adgroup result for advertiser_id "
        f"{advertiser_id} from "
        f"{start_date} to "
        f"{end_date}..."
    )

    while records:

        try:

            resp = requests.get(
                campaign_insights_url,
                headers=headers,
                json=adgroup_payload,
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
                "⚠️ [EXTRACT] Failed to extract TikTok Ads adgroup result for advertiser_id "
                f"{advertiser_id} from "
                f"{start_date} to "
                f"{end_date} due to request error "
                f"{type(e).__name__} then this request is eligible to retry."
            )

            error.retryable = True

            raise error from e

        except requests.exceptions.HTTPError as e:

            status = e.response.status_code if e.response is not None else None

        # Retryable HTTP request error
            if status is not None and (status >= 500 or status == 429):

                error = RuntimeError(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads adgroup result for advertiser_id "
                    f"{advertiser_id} from "
                    f"{start_date} to "
                    f"{end_date} due to HTTP error "
                    f"{status} then this request is eligible to retry."
                )

                error.retryable = True

                raise error from e

        # Non-retryable HTTP request error
            error = RuntimeError(
                "❌ [EXTRACT] Failed to extract TikTok Ads adgroup result for advertiser_id "
                f"{advertiser_id} from "
                f"{start_date} to "
                f"{end_date} due to HTTP error "
                f"{status} then this request is not eligible to retry."
            )

            error.retryable = False

            raise error from e

        # Unknown non-retryable error
        except Exception as e:

            error = RuntimeError(
                "❌ [EXTRACT] Failed to extract TikTok Ads adgroup result for advertiser_id "
                f"{advertiser_id} from "
                f"{start_date} to "
                f"{end_date} due to "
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
                    "❌ [EXTRACT] Failed to extract TikTok Ads adgroup result for advertiser_id "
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
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads adgroup result for advertiser_id "
                    f"{advertiser_id} from "
                    f"{start_date} to "
                    f"{end_date} due to API error "
                    f"{message} with error code "
                    f"{code} then this request is eligible to retry."
                )

                error.retryable = True

                raise error

        # Non-retryable API error
            error = RuntimeError(
                "❌ [EXTRACT] Failed to extract TikTok Ads adgroup result for advertiser_id "
                f"{advertiser_id} from "
                f"{start_date} to "
                f"{end_date} due to API error "
                f"{message} with error code "
                f"{code} then this request is not eligible to retry."
            )

            error.retryable = False

            raise error

        block = data.get("data") or {}

        batch = block.get("list") or []

        adgroup_records.extend(batch)

        page_info = block.get("page_info") or {}

        total_page = page_info.get("total_page")

        # Stop pagination on empty page
        if not batch:

            break

        # Stop pagination by total_page from page_info
        if total_page is not None:

            if adgroup_payload["page"] >= int(total_page):

                break

        # Stop pagination by page_size when page_info is missing
        elif len(batch) < adgroup_payload["page_size"]:

            break

        adgroup_payload["page"] += 1

    # Sum adgroup result by campaign because campaign level result is always 0
    campaign_results: dict[tuple[str, str], float] = {}

    for adgroup_record in adgroup_records:

        adgroup_metrics = adgroup_record.get("metrics") or {}

        adgroup_dimensions = adgroup_record.get("dimensions") or {}

        result_key = (
            str(adgroup_metrics.get("campaign_id")),
            adgroup_dimensions.get("stat_time_day"),
        )

        result_value = pd.to_numeric(adgroup_metrics.get("result"), errors="coerce")

        campaign_results[result_key] = campaign_results.get(result_key, 0) + (0 if pd.isna(result_value) else result_value)

    rows = []

    for record in records:

        row = {}

        row.update(record.get("dimensions", {}))

        row.update(record.get("metrics", {}))

        row["result"] = campaign_results.get(
            (
                str(row.get("campaign_id")),
                row.get("stat_time_day"),
            ),
            0,
        )

        row["advertiser_id"] = advertiser_id

        rows.append(row)

    df = pd.DataFrame(rows)

    print(
        "✅ [EXTRACT] Successfully extracted TikTok Ads campaign insights with "
        f"{len(df)} row(s) for advertiser_id "
        f"{advertiser_id} from "
        f"{start_date} to "
        f"{end_date}."
    )

    return df