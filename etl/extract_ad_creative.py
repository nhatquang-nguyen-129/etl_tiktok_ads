import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import requests
import pandas as pd

def extract_ad_creative(
    access_token: str,
    advertiser_id: str,
    ads: list[dict],
) -> pd.DataFrame:
    """
    Extract TikTok Ads ad creative
    ---
    Principles:
        1. Request identities once per call
        2. Request post cover per item
        3. Fall back to identity posts
        4. Defer transiently failed ad_ids
        5. Return rows with failed ad_ids
    ---
    Returns:
        1. pandas.DataFrame:
            Flattened ad creative records
    """

    # Validate input
    headers = {
        "Access-Token": access_token,
    }

    timeout = (
        30,
        600,
    )

    ad_creative_columns = [
        "advertiser_id",
        "ad_id",
        "tiktok_item_id",
        "video_cover_url",
    ]

    post_ads = [
        ad
        for ad in ads
        if isinstance(ad.get("tiktok_item_id"), str)
        and ad.get("tiktok_item_id")
        and isinstance(ad.get("identity_id"), str)
        and ad.get("identity_id")
        and isinstance(ad.get("identity_type"), str)
        and ad.get("identity_type")
    ]

    if len(post_ads) < len(ads):

        print(
            "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative for "
            f"{len(ads) - len(post_ads)}/{len(ads)} ad_id(s) due to missing TikTok post identity then these ad_id(s) will be skipped."
        )

    if not post_ads:

        print(
            "⚠️ [EXTRACT] No input ad_ids with TikTok post for TikTok Ads advertiser_id "
            f"{advertiser_id} then extraction will be suspended."
        )

        df = pd.DataFrame(columns=ad_creative_columns)

        df.attrs["failed_ad_ids"] = []

        df.attrs["retryable"] = False

        return df

    # Make TikTok Ads API call for identity authorization
    identity_url = "https://business-api.tiktok.com/open_api/v1.3/identity/get/"

    params = {
        "advertiser_id": advertiser_id,
    }

    try:

        print(
            "🔍 [EXTRACT] Extracting TikTok Ads identity list for advertiser_id "
            f"{advertiser_id}..."
        )

        resp = requests.get(
            identity_url,
            headers=headers,
            params=params,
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
            "⚠️ [EXTRACT] Failed to extract TikTok Ads identity list for advertiser_id "
            f"{advertiser_id} due to request error "
            f"{type(e).__name__} then this request is eligible to retry."
        )

        df = pd.DataFrame(columns=ad_creative_columns)

        df.attrs["failed_ad_ids"] = [ad["ad_id"] for ad in post_ads]

        df.attrs["retryable"] = True

        return df

    except requests.exceptions.HTTPError as e:

        status = e.response.status_code if e.response is not None else None

        # Retryable HTTP request error
        if status is not None and (status >= 500 or status == 429):

            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads identity list for advertiser_id "
                f"{advertiser_id} due to HTTP error "
                f"{status} then this request is eligible to retry."
            )

            df = pd.DataFrame(columns=ad_creative_columns)

            df.attrs["failed_ad_ids"] = [ad["ad_id"] for ad in post_ads]

            df.attrs["retryable"] = True

            return df

        # Non-retryable HTTP request error
        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract TikTok Ads identity list for advertiser_id "
            f"{advertiser_id} due to HTTP error "
            f"{status} then this request is not eligible to retry."
        )

        error.retryable = False

        raise error from e

        # Unknown non-retryable error
    except Exception as e:

        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract TikTok Ads identity list for advertiser_id "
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
                "❌ [EXTRACT] Failed to extract TikTok Ads identity list for advertiser_id "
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
                "⚠️ [EXTRACT] Failed to extract TikTok Ads identity list for advertiser_id "
                f"{advertiser_id} due to API error "
                f"{message} with error code "
                f"{code} then this request is eligible to retry."
            )

            df = pd.DataFrame(columns=ad_creative_columns)

            df.attrs["failed_ad_ids"] = [ad["ad_id"] for ad in post_ads]

            df.attrs["retryable"] = True

            return df

        # Non-retryable API error
        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract TikTok Ads identity list for advertiser_id "
            f"{advertiser_id} due to API error "
            f"{message} with error code "
            f"{code} then this request is not eligible to retry."
        )

        error.retryable = False

        raise error

    identity_list = (data.get("data") or {}).get("identity_list") or []

    authorized_bc_ids = {
        identity.get("identity_id"): identity.get("identity_authorized_bc_id")
        for identity in identity_list
    }

    print(
        "✅ [EXTRACT] Successfully extracted TikTok Ads identity list with "
        f"{len(identity_list)} identity(s) for advertiser_id "
        f"{advertiser_id}."
    )

    # Make TikTok Ads API call for ad creative
    EXTRACT_FAILED_LIMIT = 3

    video_url = "https://business-api.tiktok.com/open_api/v1.3/identity/video/info/"

    post_keys: list[tuple[str, str, str]] = []

    post_ad_ids: dict[tuple[str, str, str], list[str]] = {}

    for ad in post_ads:

        post_key = (
            ad["identity_type"],
            ad["identity_id"],
            ad["tiktok_item_id"],
        )

        if post_key not in post_ad_ids:

            post_keys.append(post_key)

            post_ad_ids[post_key] = []

        post_ad_ids[post_key].append(ad["ad_id"])

    rows: list[dict] = []

    failed_post_keys: list[tuple[str, str, str]] = []

    fallback_post_keys: list[tuple[str, str, str]] = []

    print(
        "🔍 [EXTRACT] Extracting TikTok Ads ad creative for advertiser_id "
        f"{advertiser_id} with "
        f"{len(post_keys)} TikTok post(s) of "
        f"{len(post_ads)} ad_id(s)..."
    )

    for post_index, post_key in enumerate(post_keys):

        identity_type, identity_id, tiktok_item_id = post_key

        params = {
            "advertiser_id": advertiser_id,
            "identity_type": identity_type,
            "identity_id": identity_id,
            "item_id": tiktok_item_id,
        }

        if identity_type == "BC_AUTH_TT":

            params["identity_authorized_bc_id"] = authorized_bc_ids.get(identity_id)

        try:

            resp = requests.get(
                video_url,
                headers=headers,
                params=params,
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
                "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative for tiktok_item_id "
                f"{tiktok_item_id} due to request error "
                f"{type(e).__name__} then this request is eligible to retry."
            )

            failed_post_keys.append(post_key)

            if len(failed_post_keys) >= EXTRACT_FAILED_LIMIT:

                print(
                    "⚠️ [EXTRACT] Deferring "
                    f"{len(post_keys) - post_index - 1} remaining TikTok post(s) of TikTok Ads ad creative to next attempt..."
                )

                failed_post_keys = post_keys[post_index + 1:] + failed_post_keys

                break

            continue

        except requests.exceptions.HTTPError as e:

            status = e.response.status_code if e.response is not None else None

        # Retryable HTTP request error
            if status is not None and (status >= 500 or status == 429):

                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative for tiktok_item_id "
                    f"{tiktok_item_id} due to HTTP error "
                    f"{status} then this request is eligible to retry."
                )

                failed_post_keys.append(post_key)

                if status == 429 or len(failed_post_keys) >= EXTRACT_FAILED_LIMIT:

                    print(
                        "⚠️ [EXTRACT] Deferring "
                        f"{len(post_keys) - post_index - 1} remaining TikTok post(s) of TikTok Ads ad creative to next attempt..."
                    )

                    failed_post_keys = post_keys[post_index + 1:] + failed_post_keys

                    break

                continue

        # Non-retryable HTTP request error
            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative for tiktok_item_id "
                f"{tiktok_item_id} due to HTTP error "
                f"{status} then this TikTok post will be skipped."
            )

            continue

        # Unknown non-retryable error
        except Exception as e:

            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative for tiktok_item_id "
                f"{tiktok_item_id} due to "
                f"{type(e).__name__} then this TikTok post will be skipped."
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

                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative for tiktok_item_id "
                    f"{tiktok_item_id} due to API error "
                    f"{message} with error code "
                    f"{code} then this request is eligible to retry."
                )

                failed_post_keys.append(post_key)

                if len(failed_post_keys) >= EXTRACT_FAILED_LIMIT:

                    print(
                        "⚠️ [EXTRACT] Deferring "
                        f"{len(post_keys) - post_index - 1} remaining TikTok post(s) of TikTok Ads ad creative to next attempt..."
                    )

                    failed_post_keys = post_keys[post_index + 1:] + failed_post_keys

                    break

                continue

        # Unavailable post authorization
            if code == 40000:

                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative for tiktok_item_id "
                    f"{tiktok_item_id} due to API error "
                    f"{message} with error code "
                    f"{code} then this TikTok post will fall back to identity post list."
                )

                fallback_post_keys.append(post_key)

                continue

        # Non-retryable API error
            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative for tiktok_item_id "
                f"{tiktok_item_id} due to API error "
                f"{message} with error code "
                f"{code} then this TikTok post will be skipped."
            )

            continue

        video_detail = (data.get("data") or {}).get("video_detail") or {}

        video_cover_url = (video_detail.get("video_info") or {}).get("poster_url")

        if not video_cover_url:

            print(
                "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative for tiktok_item_id "
                f"{tiktok_item_id} due to empty poster_url then this TikTok post will be skipped."
            )

            continue

        for ad_id in post_ad_ids[post_key]:

            rows.append(
                {
                    "advertiser_id": advertiser_id,
                    "ad_id": ad_id,
                    "tiktok_item_id": tiktok_item_id,
                    "video_cover_url": video_cover_url,
                },
            )

    # Make TikTok Ads API call for ad creative fallback
    EXTRACT_FALLBACK_PAGES = 30

    fallback_url = "https://business-api.tiktok.com/open_api/v1.3/identity/video/get/"

    fallback_identity_items: dict[tuple[str, str], list[str]] = {}

    for identity_type, identity_id, tiktok_item_id in fallback_post_keys:

        fallback_identity_items.setdefault(
            (
                identity_type,
                identity_id,
            ),
            [],
        ).append(tiktok_item_id)

    fallback_identity_keys = list(fallback_identity_items)

    fallback_failed_count = 0

    fallback_row_count = 0

    if fallback_identity_keys:

        print(
            "🔍 [EXTRACT] Extracting TikTok Ads ad creative fallback for "
            f"{len(fallback_post_keys)} TikTok post(s) from identity post list of "
            f"{len(fallback_identity_keys)} identity(s)..."
        )

    for identity_index, identity_key in enumerate(fallback_identity_keys):

        identity_type, identity_id = identity_key

        remaining_item_ids = set(fallback_identity_items[identity_key])

        fallback_cover_urls: dict[str, str] = {}

        fallback_cursor = None

        fallback_retryable = False

        fallback_deferred = False

        fallback_skipped = False

        for fallback_page in range(1, EXTRACT_FALLBACK_PAGES + 1):

            params = {
                "advertiser_id": advertiser_id,
                "identity_type": identity_type,
                "identity_id": identity_id,
                "count": 20,
            }

            if fallback_cursor:

                params["cursor"] = fallback_cursor

            if identity_type == "BC_AUTH_TT":

                params["identity_authorized_bc_id"] = authorized_bc_ids.get(identity_id)

            try:

                resp = requests.get(
                    fallback_url,
                    headers=headers,
                    params=params,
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
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads identity post list for "
                    f"{len(remaining_item_ids)} TikTok post(s) due to request error "
                    f"{type(e).__name__} then this request is eligible to retry."
                )

                fallback_retryable = True

                break

            except requests.exceptions.HTTPError as e:

                status = e.response.status_code if e.response is not None else None

        # Retryable HTTP request error
                if status is not None and (status >= 500 or status == 429):

                    print(
                        "⚠️ [EXTRACT] Failed to extract TikTok Ads identity post list for "
                        f"{len(remaining_item_ids)} TikTok post(s) due to HTTP error "
                        f"{status} then this request is eligible to retry."
                    )

                    fallback_retryable = True

                    fallback_deferred = status == 429

                    break

        # Non-retryable HTTP request error
                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads identity post list for "
                    f"{len(remaining_item_ids)} TikTok post(s) due to HTTP error "
                    f"{status} then these TikTok post(s) will be skipped."
                )

                fallback_skipped = True

                break

        # Unknown non-retryable error
            except Exception as e:

                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads identity post list for "
                    f"{len(remaining_item_ids)} TikTok post(s) due to "
                    f"{type(e).__name__} then these TikTok post(s) will be skipped."
                )

                fallback_skipped = True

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
                        "❌ [EXTRACT] Failed to extract TikTok Ads identity post list for advertiser_id "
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
                        "⚠️ [EXTRACT] Failed to extract TikTok Ads identity post list for "
                        f"{len(remaining_item_ids)} TikTok post(s) due to API error "
                        f"{message} with error code "
                        f"{code} then this request is eligible to retry."
                    )

                    fallback_retryable = True

                    break

        # Non-retryable API error
                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads identity post list for "
                    f"{len(remaining_item_ids)} TikTok post(s) due to API error "
                    f"{message} with error code "
                    f"{code} then these TikTok post(s) will be skipped."
                )

                fallback_skipped = True

                break

            fallback_data = data.get("data") or {}

            for video in fallback_data.get("video_list") or []:

                if not isinstance(video, dict):

                    continue

                video_item_id = str(video.get("item_id"))

                if video_item_id not in remaining_item_ids:

                    continue

                remaining_item_ids.discard(video_item_id)

                video_cover_url = (video.get("video_info") or {}).get("poster_url")

                if not video_cover_url:

                    print(
                        "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative fallback for tiktok_item_id "
                        f"{video_item_id} due to empty poster_url then this TikTok post will be skipped."
                    )

                    continue

                fallback_cover_urls[video_item_id] = video_cover_url

            fallback_cursor = fallback_data.get("cursor")

            if not remaining_item_ids or not fallback_data.get("has_more") or not fallback_cursor:

                break

        for tiktok_item_id, video_cover_url in fallback_cover_urls.items():

            for ad_id in post_ad_ids[(identity_type, identity_id, tiktok_item_id)]:

                rows.append(
                    {
                        "advertiser_id": advertiser_id,
                        "ad_id": ad_id,
                        "tiktok_item_id": tiktok_item_id,
                        "video_cover_url": video_cover_url,
                    },
                )

                fallback_row_count += 1

        if fallback_retryable:

            failed_post_keys += [
                (identity_type, identity_id, tiktok_item_id)
                for tiktok_item_id in fallback_identity_items[identity_key]
                if tiktok_item_id in remaining_item_ids
            ]

            fallback_failed_count += 1

            if fallback_deferred or fallback_failed_count >= EXTRACT_FAILED_LIMIT:

                print(
                    "⚠️ [EXTRACT] Deferring "
                    f"{len(fallback_identity_keys) - identity_index - 1} remaining identity(s) of TikTok Ads ad creative fallback to next attempt..."
                )

                failed_post_keys += [
                    (deferred_identity_type, deferred_identity_id, tiktok_item_id)
                    for deferred_identity_type, deferred_identity_id in fallback_identity_keys[identity_index + 1:]
                    for tiktok_item_id in fallback_identity_items[(deferred_identity_type, deferred_identity_id)]
                ]

                break

            continue

        if fallback_skipped:

            continue

        for tiktok_item_id in fallback_identity_items[identity_key]:

            if tiktok_item_id in remaining_item_ids:

                print(
                    "⚠️ [EXTRACT] Failed to extract TikTok Ads ad creative fallback for tiktok_item_id "
                    f"{tiktok_item_id} due to post not found in identity post list within "
                    f"{fallback_page} page(s) then this TikTok post will be skipped."
                )

    if fallback_identity_keys:

        print(
            "✅ [EXTRACT] Successfully extracted TikTok Ads ad creative fallback with "
            f"{fallback_row_count} row(s) from "
            f"{len(fallback_post_keys)} TikTok post(s)."
        )

    failed_ad_ids = [
        ad_id
        for post_key in failed_post_keys
        for ad_id in post_ad_ids[post_key]
    ]

    df = pd.DataFrame(
        rows,
        columns=ad_creative_columns,
    )

    df.attrs["failed_ad_ids"] = failed_ad_ids

    df.attrs["retryable"] = bool(failed_ad_ids)

    if failed_ad_ids:

        print(
            "⚠️ [EXTRACT] Partially extracted TikTok Ads ad creative with "
            f"{len(df)}/{len(post_ads)} row(s) for advertiser_id "
            f"{advertiser_id} and "
            f"{len(failed_ad_ids)} ad_id(s) eligible to retry."
        )

    else:

        print(
            "✅ [EXTRACT] Successfully extracted TikTok Ads ad creative with "
            f"{len(df)}/{len(post_ads)} row(s) for advertiser_id "
            f"{advertiser_id}."
        )

    return df