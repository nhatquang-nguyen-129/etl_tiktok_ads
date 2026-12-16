import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import requests
import pandas as pd

def extract_campaign_metadata(
    access_token: str,
    advertiser_id: str,
    campaign_ids: list[str],
) -> pd.DataFrame:
    """
    Extract TikTok Ads campaign metadata
    ---
    Principles:
        1. Request advertiser name once
        2. Request metadata per campaign_id
        3. Request adgroup goals in batches
        4. Defer transiently failed campaign_ids
        5. Return rows with failed campaign_ids
    ---
    Returns:
        1. pandas.DataFrame:
            Flattened campaign metadata records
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

    campaign_metadata_columns = [
        "advertiser_id",
        "advertiser_name",
        "currency",
        "campaign_id",
        "campaign_name",
        "operation_status",
        "objective_type",
        "optimization_goal",
    ]

    if not campaign_ids:

        print(
            "⚠️ [EXTRACT] No input campaign_ids for TikTok Ads advertiser_id "
            f"{advertiser_id} then extraction will be suspended."
        )

        df = pd.DataFrame(columns=campaign_metadata_columns)

        df.attrs["failed_campaign_ids"] = []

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

        df = pd.DataFrame(columns=campaign_metadata_columns)

        df.attrs["failed_campaign_ids"] = list(campaign_ids)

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

            df = pd.DataFrame(columns=campaign_metadata_columns)

            df.attrs["failed_campaign_ids"] = list(campaign_ids)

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

            df = pd.DataFrame(columns=campaign_metadata_columns)

            df.attrs["failed_campaign_ids"] = list(campaign_ids)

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

    currency = advertiser_list[0].get("currency") if advertiser_list else None

    if advertiser_name is None:

        print(
            "⚠️ [EXTRACT] Failed to extract TikTok Ads advertiser_name for advertiser_id "
            f"{advertiser_id} due to empty advertiser list then advertiser_name will be empty."
        )

    else:

        print(
            "✅ [EXTRACT] Successfully extracted TikTok Ads advertiser_name "
            f"{advertiser_name} with currency "
            f"{currency} for advertiser_id "
            f"{advertiser_id}."
        )

    # Make TikTok Ads API call for campaign metadata
    EXTRACT_FAILED_LIMIT = 3

    campaign_metadata_url = "https://business-api.tiktok.com/open_api/v1.3/campaign/get/"

    fields = [
        "advertiser_id",
        "campaign_id",
        "campaign_name",
        "campaign_type",
        "operation_status",
        "objective_type",
    ]

    rows: list[dict] = []

    failed_campaign_ids: list[str] = []

    print(
        "🔍 [EXTRACT] Extracting TikTok Ads campaign metadata for advertiser_id "
        f"{advertiser_id} with "
        f"{len(campaign_ids)} campaign_id(s)..."
    )

    for campaign_id in campaign_ids:

        try:

            payload = {
                "advertiser_id": advertiser_id,
                "filtering": {"campaign_ids": [campaign_id]},
                "fields": fields,
            }

            resp = requests.get(
                campaign_metadata_url,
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
                "⚠️ [EXTRACT] Failed to extract TikTok Ads campaign metadata for campaign_id "
                f"{campaign_id} due to request error "
                f"{type(e).__name__} then this request is eligible to retry."
            )

            failed_campaign_ids.append(campaign_id)

            if len(failed_campaign_ids) >= EXTRACT_FAILED_LIMIT:

                print(
                    "⚠️ [EXTRACT] Deferring "
                    f"{len(campaign_ids) - campaign_ids.index(campaign_id) - 1} remaining campaign_id(s) of TikTok Ads campaign metadata to next attempt..."
                )

                failed_campaign_ids = campaign_ids[campaign_ids.index(campaign_id) + 1:] + failed_campaign_ids

                break

            continue

        except requests.exceptions.HTTPError as e:

            status = e.response.status_code if e.response is not None else None

        # Retryable HTTP request error
            if status is not None and (status >= 500 or status == 429):

                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads campaign metadata for campaign_id "
                    f"{campaign_id} due to HTTP error "
                    f"{status} then this request is eligible to retry."
                )

                failed_campaign_ids.append(campaign_id)

                if status == 429 or len(failed_campaign_ids) >= EXTRACT_FAILED_LIMIT:

                    print(
                        "⚠️ [EXTRACT] Deferring "
                        f"{len(campaign_ids) - campaign_ids.index(campaign_id) - 1} remaining campaign_id(s) of TikTok Ads campaign metadata to next attempt..."
                    )

                    failed_campaign_ids = campaign_ids[campaign_ids.index(campaign_id) + 1:] + failed_campaign_ids

                    break

                continue

        # Non-retryable HTTP request error
            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads campaign metadata for campaign_id "
                f"{campaign_id} due to HTTP error "
                f"{status} then this campaign_id will be skipped."
            )

            continue

        # Unknown non-retryable error
        except Exception as e:

            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads campaign metadata for campaign_id "
                f"{campaign_id} due to "
                f"{type(e).__name__} then this campaign_id will be skipped."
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
                    "❌ [EXTRACT] Failed to extract TikTok Ads campaign metadata for advertiser_id "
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
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads campaign metadata for campaign_id "
                    f"{campaign_id} due to API error "
                    f"{message} with error code "
                    f"{code} then this request is eligible to retry."
                )

                failed_campaign_ids.append(campaign_id)

                if len(failed_campaign_ids) >= EXTRACT_FAILED_LIMIT:

                    print(
                        "⚠️ [EXTRACT] Deferring "
                        f"{len(campaign_ids) - campaign_ids.index(campaign_id) - 1} remaining campaign_id(s) of TikTok Ads campaign metadata to next attempt..."
                    )

                    failed_campaign_ids = campaign_ids[campaign_ids.index(campaign_id) + 1:] + failed_campaign_ids

                    break

                continue

        # Non-retryable API error
            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads campaign metadata for campaign_id "
                f"{campaign_id} due to API error "
                f"{message} with error code "
                f"{code} then this campaign_id will be skipped."
            )

            continue

        block = data.get("data") or {}

        batch = block.get("list") or []

        if batch:

            campaign = batch[0]

            rows.append(
                {
                    "advertiser_id": advertiser_id,
                    "advertiser_name": advertiser_name,
                    "currency": currency,
                    "campaign_id": campaign.get("campaign_id"),
                    "campaign_name": campaign.get("campaign_name"),
                    "operation_status": campaign.get("operation_status"),
                    "objective_type": campaign.get("objective_type"),
                    "optimization_goal": None,
                },
            )

    # Make TikTok Ads API call for adgroup optimization_goal
    adgroup_url = "https://business-api.tiktok.com/open_api/v1.3/adgroup/get/"

    adgroup_fields = [
        "adgroup_id",
        "campaign_id",
        "optimization_goal",
    ]

    campaign_batch_size = 100

    goal_campaign_ids = sorted(
        {
            row["campaign_id"]
            for row in rows
            if row["campaign_id"]
        }
    )

    campaign_batches = [
        goal_campaign_ids[i:i + campaign_batch_size]
        for i in range(0, len(goal_campaign_ids), campaign_batch_size)
    ]

    optimization_goals: dict[str, set[str]] = {}

    failed_goal_campaign_ids: list[str] = []

    defer_remaining_batches = False

    print(
        "🔍 [EXTRACT] Extracting TikTok Ads adgroup optimization_goal for advertiser_id "
        f"{advertiser_id} with "
        f"{len(goal_campaign_ids)} campaign_id(s) in "
        f"{len(campaign_batches)} batch(es)..."
    )

    for batch_index, campaign_batch in enumerate(campaign_batches):

        page = 1

        while True:

            try:

                payload = {
                    "advertiser_id": advertiser_id,
                    "filtering": {"campaign_ids": campaign_batch},
                    "fields": adgroup_fields,
                    "page_size": 1000,
                    "page": page,
                }

                resp = requests.get(
                    adgroup_url,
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
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads adgroup optimization_goal for "
                    f"{len(campaign_batch)} campaign_id(s) due to request error "
                    f"{type(e).__name__} then this request is eligible to retry."
                )

                failed_goal_campaign_ids.extend(campaign_batch)

                break

            except requests.exceptions.HTTPError as e:

                status = e.response.status_code if e.response is not None else None

        # Retryable HTTP request error
                if status is not None and (status >= 500 or status == 429):

                    print(
                        "⚠️ [EXTRACT] Failed to extract TikTok Ads adgroup optimization_goal for "
                        f"{len(campaign_batch)} campaign_id(s) due to HTTP error "
                        f"{status} then this request is eligible to retry."
                    )

                    if status == 429:

                        failed_goal_campaign_ids.extend(
                            campaign_id
                            for remaining_batch in campaign_batches[batch_index:]
                            for campaign_id in remaining_batch
                        )

                        defer_remaining_batches = True

                        break

                    failed_goal_campaign_ids.extend(campaign_batch)

                    break

        # Non-retryable HTTP request error
                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads adgroup optimization_goal for "
                    f"{len(campaign_batch)} campaign_id(s) due to HTTP error "
                    f"{status} then optimization_goal will be empty."
                )

                break

        # Unknown non-retryable error
            except Exception as e:

                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads adgroup optimization_goal for "
                    f"{len(campaign_batch)} campaign_id(s) due to "
                    f"{type(e).__name__} then optimization_goal will be empty."
                )

                break

            code = data.get("code")

            message = data.get("message")

            if code != 0:

        # Expired token
                if code in {
                    40100,
                    40101,
                }:

                    error = RuntimeError(
                        "❌ [EXTRACT] Failed to extract TikTok Ads adgroup optimization_goal for advertiser_id "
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
                        "⚠️ [EXTRACT] Failed to extract TikTok Ads adgroup optimization_goal for "
                        f"{len(campaign_batch)} campaign_id(s) due to API error "
                        f"{message} with error code "
                        f"{code} then this request is eligible to retry."
                    )

                    failed_goal_campaign_ids.extend(campaign_batch)

                    break

        # Non-retryable API error
                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads adgroup optimization_goal for "
                    f"{len(campaign_batch)} campaign_id(s) due to API error "
                    f"{message} with error code "
                    f"{code} then optimization_goal will be empty."
                )

                break

            block = data.get("data") or {}

            for adgroup in block.get("list") or []:

                if adgroup.get("optimization_goal"):

                    optimization_goals.setdefault(str(adgroup.get("campaign_id")), set()).add(adgroup.get("optimization_goal"))

            total_page = (block.get("page_info") or {}).get("total_page") or 1

            if page >= int(total_page):

                break

            page += 1

        if defer_remaining_batches:

            break

    mixed_goal_campaign_ids = [
        campaign_id
        for campaign_id, goals in optimization_goals.items()
        if len(goals) > 1
    ]

    for row in rows:

        goals = optimization_goals.get(str(row["campaign_id"]), set())

        row["optimization_goal"] = next(iter(goals)) if len(goals) == 1 else None

    if mixed_goal_campaign_ids:

        print(
            "⚠️ [EXTRACT] Failed to resolve TikTok Ads campaign optimization_goal for "
            f"{len(mixed_goal_campaign_ids)} campaign_id(s) due to multiple adgroup goals then optimization_goal will be empty."
        )

    if failed_goal_campaign_ids:

        deferred_campaign_ids = [
            row["campaign_id"]
            for row in rows
            if row["campaign_id"] in set(failed_goal_campaign_ids)
        ]

        rows = [
            row
            for row in rows
            if row["campaign_id"] not in set(failed_goal_campaign_ids)
        ]

        failed_campaign_ids = failed_campaign_ids + deferred_campaign_ids

        print(
            "⚠️ [EXTRACT] Deferring "
            f"{len(deferred_campaign_ids)} campaign_id(s) of TikTok Ads campaign metadata to next attempt due to missing adgroup optimization_goal..."
        )

    else:

        print(
            "✅ [EXTRACT] Successfully extracted TikTok Ads adgroup optimization_goal for "
            f"{len(optimization_goals)}/{len(goal_campaign_ids)} campaign_id(s) for advertiser_id "
            f"{advertiser_id}."
        )

    df = pd.DataFrame(
        rows,
        columns=campaign_metadata_columns,
    )

    df.attrs["failed_campaign_ids"] = failed_campaign_ids

    df.attrs["retryable"] = bool(failed_campaign_ids)

    if failed_campaign_ids:

        print(
            "⚠️ [EXTRACT] Partially extracted TikTok Ads campaign metadata with "
            f"{len(df)}/{len(campaign_ids)} row(s) for advertiser_id "
            f"{advertiser_id} and "
            f"{len(failed_campaign_ids)} campaign_id(s) eligible to retry."
        )

    else:

        print(
            "✅ [EXTRACT] Successfully extracted TikTok Ads campaign metadata with "
            f"{len(df)}/{len(campaign_ids)} row(s) for advertiser_id "
            f"{advertiser_id}."
        )

    return df