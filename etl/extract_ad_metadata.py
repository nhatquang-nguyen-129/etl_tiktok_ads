import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import requests
import pandas as pd

def extract_ad_metadata(
    access_token: str,
    advertiser_id: str,
    ad_ids: list[str],
) -> pd.DataFrame:
    """
    Extract TikTok Ads ad metadata
    ---
    Principles:
        1. Request advertiser name once
        2. Request metadata per ad_id
        3. Skip permanently failed ad_ids
        4. Defer transiently failed ad_ids
        5. Return rows with failed ad_ids
    ---
    Returns:
        1. pandas.DataFrame:
            Flattened ad metadata records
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

    ad_metadata_columns = [
        "advertiser_id",
        "advertiser_name",
        "ad_id",
        "ad_name",
        "adgroup_id",
        "adgroup_name",
        "campaign_id",
        "campaign_name",
        "operation_status",
        "create_time",
        "ad_format",
        "optimization_event",
        "video_id",
    ]

    if not ad_ids:

        print(
            "⚠️ [EXTRACT] No input ad_ids for TikTok Ads advertiser_id "
            f"{advertiser_id} then extraction will be suspended."
        )

        df = pd.DataFrame(columns=ad_metadata_columns)

        df.attrs["failed_ad_ids"] = []

        df.attrs["retryable"] = False

        return df

    # Make TikTok Ads API call for advertiser_name
    advertiser_url = "https://business-api.tiktok.com/open_api/v1.3/advertiser/info/"

    payload = {"advertiser_ids": [advertiser_id]}

    try:

        print(
            "🔍 [EXTRACT] Extracting TikTok Ads advertiser_name for advertiser_id "
            f"{advertiser_id}..."
        )

        resp = requests.get(
            advertiser_url,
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

        print(
            "⚠️ [EXTRACT] Failed to extract TikTok Ads advertiser_name for advertiser_id "
            f"{advertiser_id} due to request error "
            f"{type(e).__name__} then this request is eligible to retry."
        )

        df = pd.DataFrame(columns=ad_metadata_columns)

        df.attrs["failed_ad_ids"] = list(ad_ids)

        df.attrs["retryable"] = True

        return df

    except requests.exceptions.HTTPError as e:

        status = e.response.status_code if e.response is not None else None

        # Retryable HTTP request error
        if status is not None and (status >= 500 or status == 429):

            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads advertiser_name for advertiser_id "
                f"{advertiser_id} due to HTTP error "
                f"{status} then this request is eligible to retry."
            )

            df = pd.DataFrame(columns=ad_metadata_columns)

            df.attrs["failed_ad_ids"] = list(ad_ids)

            df.attrs["retryable"] = True

            return df

        # Non-retryable HTTP request error
        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract TikTok Ads advertiser_name for advertiser_id "
            f"{advertiser_id} due to HTTP error "
            f"{status} then this request is not eligible to retry."
        )

        error.retryable = False

        raise error from e

        # Unknown non-retryable error
    except Exception as e:

        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract TikTok Ads advertiser_name for advertiser_id "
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
                "❌ [EXTRACT] Failed to extract TikTok Ads advertiser_name for advertiser_id "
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

            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads advertiser_name for advertiser_id "
                f"{advertiser_id} due to API error "
                f"{message} with error code "
                f"{code} then this request is eligible to retry."
            )

            df = pd.DataFrame(columns=ad_metadata_columns)

            df.attrs["failed_ad_ids"] = list(ad_ids)

            df.attrs["retryable"] = True

            return df

        # Non-retryable API error
        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract TikTok Ads advertiser_name for advertiser_id "
            f"{advertiser_id} due to API error "
            f"{message} with error code "
            f"{code} then this request is not eligible to retry."
        )

        error.retryable = False

        raise error

    advertiser_list = (data.get("data") or {}).get("list") or []

    advertiser_name = advertiser_list[0].get("name") if advertiser_list else None

    if advertiser_name is None:

        print(
            "⚠️ [EXTRACT] Failed to extract TikTok Ads advertiser_name for advertiser_id "
            f"{advertiser_id} due to empty advertiser list then advertiser_name will be empty."
        )

    else:

        print(
            "✅ [EXTRACT] Successfully extracted TikTok Ads advertiser_name "
            f"{advertiser_name} for advertiser_id "
            f"{advertiser_id}."
        )

    # Make TikTok Ads API call for ad metadata
    EXTRACT_FAILED_LIMIT = 3

    ad_metadata_url = "https://business-api.tiktok.com/open_api/v1.3/ad/get/"

    fields = [
        "ad_id",
        "ad_name",
        "adgroup_id",
        "adgroup_name",
        "campaign_id",
        "campaign_name",
        "operation_status",
        "create_time",
        "ad_format",
        "optimization_event",
        "video_id",
    ]

    rows: list[dict] = []

    failed_ad_ids: list[str] = []

    print(
        "🔍 [EXTRACT] Extracting TikTok Ads ad metadata for advertiser_id "
        f"{advertiser_id} with "
        f"{len(ad_ids)} ad_id(s)..."
    )

    for ad_id in ad_ids:

        try:

            payload = {
                "advertiser_id": advertiser_id,
                "filtering": {"ad_ids": [ad_id]},
                "fields": fields,
            }

            resp = requests.get(
                ad_metadata_url,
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

            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads ad metadata for ad_id "
                f"{ad_id} due to request error "
                f"{type(e).__name__} then this request is eligible to retry."
            )

            failed_ad_ids.append(ad_id)

            if len(failed_ad_ids) >= EXTRACT_FAILED_LIMIT:

                print(
                    "⚠️ [EXTRACT] Deferring "
                    f"{len(ad_ids) - ad_ids.index(ad_id) - 1} remaining ad_id(s) of TikTok Ads ad metadata to next attempt..."
                )

                failed_ad_ids = ad_ids[ad_ids.index(ad_id) + 1:] + failed_ad_ids

                break

            continue

        except requests.exceptions.HTTPError as e:

            status = e.response.status_code if e.response is not None else None

        # Retryable HTTP request error
            if status is not None and (status >= 500 or status == 429):

                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads ad metadata for ad_id "
                    f"{ad_id} due to HTTP error "
                    f"{status} then this request is eligible to retry."
                )

                failed_ad_ids.append(ad_id)

                if status == 429 or len(failed_ad_ids) >= EXTRACT_FAILED_LIMIT:

                    print(
                        "⚠️ [EXTRACT] Deferring "
                        f"{len(ad_ids) - ad_ids.index(ad_id) - 1} remaining ad_id(s) of TikTok Ads ad metadata to next attempt..."
                    )

                    failed_ad_ids = ad_ids[ad_ids.index(ad_id) + 1:] + failed_ad_ids

                    break

                continue

        # Non-retryable HTTP request error
            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads ad metadata for ad_id "
                f"{ad_id} due to HTTP error "
                f"{status} then this ad_id will be skipped."
            )

            continue

        # Unknown non-retryable error
        except Exception as e:

            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads ad metadata for ad_id "
                f"{ad_id} due to "
                f"{type(e).__name__} then this ad_id will be skipped."
            )

            continue

        code = data.get("code")

        message = data.get("message")

        if code != 0:

        # Expired token
            if code in {
                40100,
                40101,
            }:

                error = RuntimeError(
                    "❌ [EXTRACT] Failed to extract TikTok Ads ad metadata for advertiser_id "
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

                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads ad metadata for ad_id "
                    f"{ad_id} due to API error "
                    f"{message} with error code "
                    f"{code} then this request is eligible to retry."
                )

                failed_ad_ids.append(ad_id)

                if len(failed_ad_ids) >= EXTRACT_FAILED_LIMIT:

                    print(
                        "⚠️ [EXTRACT] Deferring "
                        f"{len(ad_ids) - ad_ids.index(ad_id) - 1} remaining ad_id(s) of TikTok Ads ad metadata to next attempt..."
                    )

                    failed_ad_ids = ad_ids[ad_ids.index(ad_id) + 1:] + failed_ad_ids

                    break

                continue

        # Non-retryable API error
            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads ad metadata for ad_id "
                f"{ad_id} due to API error "
                f"{message} with error code "
                f"{code} then this ad_id will be skipped."
            )

            continue

        block = data.get("data") or {}

        batch = block.get("list") or []

        if batch:

            ad = batch[0]

            rows.append(
                {
                    "advertiser_id": advertiser_id,
                    "advertiser_name": advertiser_name,
                    "ad_id": ad.get("ad_id"),
                    "ad_name": ad.get("ad_name"),
                    "adgroup_id": ad.get("adgroup_id"),
                    "adgroup_name": ad.get("adgroup_name"),
                    "campaign_id": ad.get("campaign_id"),
                    "campaign_name": ad.get("campaign_name"),
                    "operation_status": ad.get("operation_status"),
                    "create_time": ad.get("create_time"),
                    "ad_format": ad.get("ad_format"),
                    "optimization_event": ad.get("optimization_event"),
                    "video_id": ad.get("video_id"),
                },
            )

    df = pd.DataFrame(
        rows,
        columns=ad_metadata_columns,
    )

    df.attrs["failed_ad_ids"] = failed_ad_ids

    df.attrs["retryable"] = bool(failed_ad_ids)

    if failed_ad_ids:

        print(
            "⚠️ [EXTRACT] Partially extracted TikTok Ads ad metadata with "
            f"{len(df)}/{len(ad_ids)} row(s) for advertiser_id "
            f"{advertiser_id} and "
            f"{len(failed_ad_ids)} ad_id(s) eligible to retry."
        )

    else:

        print(
            "✅ [EXTRACT] Successfully extracted TikTok Ads ad metadata with "
            f"{len(df)}/{len(ad_ids)} row(s) for advertiser_id "
            f"{advertiser_id}."
        )

    return df