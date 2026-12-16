import os
import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

from datetime import datetime, timedelta
import pandas as pd
import time

from etl.extract_ad_insights import extract_ad_insights
from etl.extract_ad_metadata import extract_ad_metadata
from etl.extract_ad_creative import extract_ad_creative
from etl.extract_campaign_metadata import extract_campaign_metadata
from etl.transform_ad_insights import transform_ad_insights
from etl.transform_ad_metadata import transform_ad_metadata
from etl.transform_campaign_metadata import transform_campaign_metadata
from etl.load_ad_insights import load_ad_insights
from etl.load_ad_metadata import load_ad_metadata
from etl.load_ad_creative import load_ad_creative
from etl.load_campaign_metadata import load_campaign_metadata

from dbt.run import dbt_tiktok_ads

COMPANY = os.getenv("COMPANY")

PROJECT = os.getenv("PROJECT")

DEPARTMENT = os.getenv("DEPARTMENT")

ACCOUNT = os.getenv("ACCOUNT")

def dags_ad_insights(
    *,
    access_token: str,
    advertiser_id: str,
    start_date: str,
    end_date: str,
) -> None:
    """
    DAG Orchestration for TikTok Ads ad insights
    ---
    Principles:
        1. Process ad insights by day
        2. Process ad metadata for ad_ids
        3. Process ad creative for ad_ids
        4. Process campaign metadata for campaign_ids
        5. Build ad mart with dbt
    ---
    Returns:
        None
    """

    print(
        "🔄 [DAGS] Trigger to update TikTok Ads ad insights with advertiser_id "
        f"{advertiser_id} from "
        f"{start_date} to "
        f"{end_date}..."
    )

    # ETL for TikTok Ads ad insights
    DAGS_INSIGHTS_ATTEMPTS = 3

    DAGS_INSIGHTS_COOLDOWN = 60

    dags_start_date = datetime.strptime(start_date, "%Y-%m-%d").date()

    dags_end_date   = datetime.strptime(end_date, "%Y-%m-%d").date()

    total_ad_ids: set[str] = set()

    while dags_start_date <= dags_end_date:

        dags_split_date = dags_start_date.strftime("%Y-%m-%d")

        for attempt in range(1, DAGS_INSIGHTS_ATTEMPTS + 1):

            try:

        # Extract
                print(
                    "🔄 [DAGS] Trigger to extract TikTok Ads ad insights from advertiser_id "
                    f"{advertiser_id} with "
                    f"{dags_split_date} for "
                    f"{attempt}/{DAGS_INSIGHTS_ATTEMPTS} attempts..."
                )

                insights = extract_ad_insights(
                    access_token=access_token,
                    advertiser_id=advertiser_id,
                    start_date=dags_split_date,
                    end_date=dags_split_date,
                )

                if insights.empty:

                    print(
                        "⚠️ [DAGS] No TikTok Ads ad insights extracted from advertiser_id "
                        f"{advertiser_id} then DAG execution for "
                        f"{dags_split_date} will be suspended."
                    )

                    break

        # Transform
                print(
                    "🔄 [DAGS] Trigger to transform TikTok Ads ad insights from advertiser_id "
                    f"{advertiser_id} with "
                    f"{dags_split_date} for "
                    f"{len(insights)} row(s)..."
                )

                insights = transform_ad_insights(insights)

        # Load
                year  = pd.to_datetime(insights["date"].iloc[0]).year

                month = pd.to_datetime(insights["date"].iloc[0]).month

                daily_ad_ids = set(insights["ad_id"].dropna().unique())

                total_ad_ids.update(daily_ad_ids)

                _ad_insights_direction = (
                    f"{PROJECT}."
                    f"{COMPANY}_dataset_tiktok_api_raw."
                    f"{COMPANY}_table_tiktok_{DEPARTMENT}_{ACCOUNT}_ad_m{month:02d}{year}"
                )

                print(
                    "🔄 [DAGS] Trigger to load TikTok Ads ad insights from advertiser_id "
                    f"{advertiser_id} for "
                    f"{dags_split_date} to direction "
                    f"{_ad_insights_direction}..."
                )

                load_ad_insights(
                    df=insights,
                    direction=_ad_insights_direction,
                )

                break

            except Exception as e:

                retryable = getattr(e, "retryable", False)

                if not retryable:

                    raise RuntimeError(
                        "❌ [DAGS] Failed to process TikTok Ads ad insights from advertiser_id "
                        f"{advertiser_id} for "
                        f"{dags_split_date} due to non-retryable error then DAG execution will be suspended."
                    ) from e

                if attempt == DAGS_INSIGHTS_ATTEMPTS:

                    raise RuntimeError(
                        "❌ [DAGS] Failed to process TikTok Ads ad insights from advertiser_id "
                        f"{advertiser_id} for "
                        f"{dags_split_date} with "
                        f"{attempt}/{DAGS_INSIGHTS_ATTEMPTS} attempt(s) due to exceeded attempt limit then DAG execution will be suspended."
                    ) from e

                print(
                    "⚠️ [DAGS] Failed to process TikTok Ads ad insights from advertiser_id "
                    f"{advertiser_id} for "
                    f"{dags_split_date} with "
                    f"{attempt}/{DAGS_INSIGHTS_ATTEMPTS} attempt(s) due to "
                    f"{e}."
                )

                wait_to_retry = 60 + (attempt - 1) * 30

                print(
                    "🔄 [DAGS] Waiting "
                    f"{wait_to_retry} second(s) before retrying TikTok Ads ad insights processing with "
                    f"{attempt}/{DAGS_INSIGHTS_ATTEMPTS} attempt(s)..."
                )

                time.sleep(wait_to_retry)

        dags_start_date += timedelta(days=1)

        if dags_start_date <= dags_end_date:

            print(
                "🔄 [DAGS] Waiting "
                f"{DAGS_INSIGHTS_COOLDOWN} second(s) cooldown before processing next date of TikTok Ads ad insights extraction..."
            )

            time.sleep(DAGS_INSIGHTS_COOLDOWN)

    # ETL for TikTok Ads ad metadata
    DAGS_AD_ATTEMPTS = 3

    if not total_ad_ids:

        print(
            "⚠️ [DAGS] No TikTok Ads ad_id appended for advertiser_id "
            f"{advertiser_id} from "
            f"{start_date} to "
            f"{end_date} then DAG execution will be suspended."
        )

        return

    remaining_ad_ids = list(total_ad_ids)

    dfs_ad_metadata = []

    for attempt in range(1, DAGS_AD_ATTEMPTS + 1):

        # Extract
        print(
            "🔄 [DAGS] Trigger to extract TikTok Ads ad metadata for "
            f"{len(remaining_ad_ids)} ad_id(s) with "
            f"{attempt}/{DAGS_AD_ATTEMPTS} attempt(s)..."
        )

        df_ad_metadata = extract_ad_metadata(
            access_token=access_token,
            advertiser_id=advertiser_id,
            ad_ids=remaining_ad_ids,
        )

        if not df_ad_metadata.empty:

            dfs_ad_metadata.append(df_ad_metadata)

        failed_ad_ids = df_ad_metadata.attrs.get("failed_ad_ids", [])

        if not dfs_ad_metadata and (not failed_ad_ids or attempt == DAGS_AD_ATTEMPTS):

            raise RuntimeError(
                "❌ [DAGS] Failed to trigger TikTok Ads ad metadata extraction for advertiser_id "
                f"{advertiser_id} with "
                f"{len(total_ad_ids)} ad_id(s) due to no row extracted then DAG execution will be suspended."
            )

        if not failed_ad_ids:

            break

        if attempt == DAGS_AD_ATTEMPTS:

            print(
                "⚠️ [DAGS] Failed to trigger TikTok Ads ad metadata extraction for "
                f"{len(failed_ad_ids)} ad_id(s) due to exceeded attempt limit then remaining ad_id(s) will be skipped."
            )

            break

        remaining_ad_ids = failed_ad_ids

        wait_to_retry = 60 + (attempt - 1) * 30

        print(
            "🔄 [DAGS] Waiting "
            f"{wait_to_retry} second(s) before retrying TikTok Ads ad metadata extraction for "
            f"{len(remaining_ad_ids)} ad_id(s) with "
            f"{attempt}/{DAGS_AD_ATTEMPTS} attempt(s)..."
        )

        time.sleep(wait_to_retry)

    df_ad_metadatas = pd.concat(dfs_ad_metadata, ignore_index=True)

    final_ad_ids = df_ad_metadatas["ad_id"].dropna().nunique()

    print(
        "✅ [DAGS] Successfully triggered TikTok Ads ad metadata extraction for "
        f"{final_ad_ids}/{len(total_ad_ids)} ad_id(s) with "
        f"{attempt}/{DAGS_AD_ATTEMPTS} attempts in total."
    )

        # Transform
    print(
        "🔄 [DAGS] Trigger to transform TikTok Ads ad metadata for "
        f"{len(df_ad_metadatas)} row(s)..."
    )

    df_ad_metadatas = transform_ad_metadata(df_ad_metadatas)

    # Load
    _ad_metadata_direction = (
        f"{PROJECT}."
        f"{COMPANY}_dataset_tiktok_api_raw."
        f"{COMPANY}_table_tiktok_{DEPARTMENT}_{ACCOUNT}_ad_metadata"
    )

    print(
        "🔄 [DAGS] Trigger to load TikTok Ads ad metadata for "
        f"{len(df_ad_metadatas)} row(s) for "
        f"{_ad_metadata_direction}..."
    )

    load_ad_metadata(
        df=df_ad_metadatas,
        direction=_ad_metadata_direction,
    )

    # ETL for TikTok Ads ad creative
    DAGS_CREATIVE_ATTEMPTS = 3

    creative_cols = [
        "ad_id",
        "identity_type",
        "identity_id",
        "tiktok_item_id",
    ]

    total_creative_ads = (
        df_ad_metadatas[creative_cols]
        .astype(object)
        .where(df_ad_metadatas[creative_cols].notna(), None)
        .to_dict("records")
    )

    remaining_creative_ads = total_creative_ads

    dfs_ad_creative = []

    for attempt in range(1, DAGS_CREATIVE_ATTEMPTS + 1):

        # Extract
        print(
            "🔄 [DAGS] Trigger to extract TikTok Ads ad creative for "
            f"{len(remaining_creative_ads)} ad_id(s) with "
            f"{attempt}/{DAGS_CREATIVE_ATTEMPTS} attempt(s)..."
        )

        df_ad_creative = extract_ad_creative(
            access_token=access_token,
            advertiser_id=advertiser_id,
            ads=remaining_creative_ads,
        )

        if not df_ad_creative.empty:

            dfs_ad_creative.append(df_ad_creative)

        failed_creative_ad_ids = df_ad_creative.attrs.get("failed_ad_ids", [])

        if not failed_creative_ad_ids:

            break

        if attempt == DAGS_CREATIVE_ATTEMPTS:

            print(
                "⚠️ [DAGS] Failed to trigger TikTok Ads ad creative extraction for "
                f"{len(failed_creative_ad_ids)} ad_id(s) due to exceeded attempt limit then remaining ad_id(s) will be skipped."
            )

            break

        remaining_creative_ads = [
            ad
            for ad in remaining_creative_ads
            if ad["ad_id"] in set(failed_creative_ad_ids)
        ]

        wait_to_retry = 60 + (attempt - 1) * 30

        print(
            "🔄 [DAGS] Waiting "
            f"{wait_to_retry} second(s) before retrying TikTok Ads ad creative extraction for "
            f"{len(remaining_creative_ads)} ad_id(s) with "
            f"{attempt}/{DAGS_CREATIVE_ATTEMPTS} attempt(s)..."
        )

        time.sleep(wait_to_retry)

    if not dfs_ad_creative:

        print(
            "⚠️ [DAGS] No TikTok Ads ad creative extracted for advertiser_id "
            f"{advertiser_id} with "
            f"{len(total_creative_ads)} ad_id(s) then ad creative loading will be skipped."
        )

    else:

        df_ad_creatives = pd.concat(dfs_ad_creative, ignore_index=True)

        print(
            "✅ [DAGS] Successfully triggered TikTok Ads ad creative extraction for "
            f"{df_ad_creatives['ad_id'].nunique()}/{len(total_creative_ads)} ad_id(s) with "
            f"{attempt}/{DAGS_CREATIVE_ATTEMPTS} attempts in total."
        )

        # Transform

            # Nothing to transform with TikTok Ads ad creative

        # Load
        _ad_creative_direction = (
            f"{PROJECT}."
            f"{COMPANY}_dataset_tiktok_api_raw."
            f"{COMPANY}_table_tiktok_{DEPARTMENT}_{ACCOUNT}_ad_creative"
        )

        print(
            "🔄 [DAGS] Trigger to load TikTok Ads ad creative for "
            f"{len(df_ad_creatives)} row(s) to "
            f"{_ad_creative_direction}..."
        )

        load_ad_creative(
            df=df_ad_creatives,
            direction=_ad_creative_direction,
        )

    # ETL for TikTok Ads campaign metadata
    DAGS_CAMPAIGN_ATTEMPTS = 3

    total_campaign_ids = set(df_ad_metadatas["campaign_id"].dropna().unique())

    if not total_campaign_ids:

        print(
            "⚠️ [DAGS] No TikTok Ads campaign_id appended for advertiser_id "
            f"{advertiser_id} from "
            f"{start_date} to "
            f"{end_date} then DAG execution will be suspended."
        )

        return

    remaining_campaign_ids = list(total_campaign_ids)

    dfs_campaign_metadata = []

    for attempt in range(1, DAGS_CAMPAIGN_ATTEMPTS + 1):

        # Extract
        print(
            "🔄 [DAGS] Trigger to extract TikTok Ads campaign metadata for "
            f"{len(remaining_campaign_ids)} campaign_id(s) with "
            f"{attempt}/{DAGS_CAMPAIGN_ATTEMPTS} attempt(s)..."
        )

        df_campaign_metadata = extract_campaign_metadata(
            access_token=access_token,
            advertiser_id=advertiser_id,
            campaign_ids=remaining_campaign_ids,
        )

        if not df_campaign_metadata.empty:

            dfs_campaign_metadata.append(df_campaign_metadata)

        failed_campaign_ids = df_campaign_metadata.attrs.get("failed_campaign_ids", [])

        if not dfs_campaign_metadata and (not failed_campaign_ids or attempt == DAGS_CAMPAIGN_ATTEMPTS):

            raise RuntimeError(
                "❌ [DAGS] Failed to trigger TikTok Ads campaign metadata extraction for advertiser_id "
                f"{advertiser_id} with "
                f"{len(total_campaign_ids)} campaign_id(s) due to no row extracted then DAG execution will be suspended."
            )

        if not failed_campaign_ids:

            break

        if attempt == DAGS_CAMPAIGN_ATTEMPTS:

            print(
                "⚠️ [DAGS] Failed to trigger TikTok Ads campaign metadata extraction for "
                f"{len(failed_campaign_ids)} campaign_id(s) due to exceeded attempt limit then remaining campaign_id(s) will be skipped."
            )

            break

        remaining_campaign_ids = failed_campaign_ids

        wait_to_retry = 60 + (attempt - 1) * 30

        print(
            "🔄 [DAGS] Waiting "
            f"{wait_to_retry} second(s) before retrying TikTok Ads campaign metadata extraction for "
            f"{len(remaining_campaign_ids)} campaign_id(s) with "
            f"{attempt}/{DAGS_CAMPAIGN_ATTEMPTS} attempt(s)..."
        )

        time.sleep(wait_to_retry)

    df_campaign_metadatas = pd.concat(dfs_campaign_metadata, ignore_index=True)

    final_campaign_ids = df_campaign_metadatas["campaign_id"].dropna().nunique()

    print(
        "✅ [DAGS] Successfully triggered TikTok Ads campaign metadata extraction for "
        f"{final_campaign_ids}/{len(total_campaign_ids)} campaign_id(s) with "
        f"{attempt}/{DAGS_CAMPAIGN_ATTEMPTS} attempts in total."
    )

        # Transform
    print(
        "🔄 [DAGS] Trigger to transform TikTok Ads campaign metadata for "
        f"{len(df_campaign_metadatas)} row(s)..."
    )

    df_campaign_metadatas = transform_campaign_metadata(df_campaign_metadatas)

        # Load
    _campaign_metadata_direction = (
        f"{PROJECT}."
        f"{COMPANY}_dataset_tiktok_api_raw."
        f"{COMPANY}_table_tiktok_{DEPARTMENT}_{ACCOUNT}_campaign_metadata"
    )

    print(
        "🔄 [DAGS] Trigger to load TikTok Ads campaign metadata for "
        f"{len(df_campaign_metadatas)} row(s) to "
        f"{_campaign_metadata_direction}..."
    )

    load_campaign_metadata(
        df=df_campaign_metadatas,
        direction=_campaign_metadata_direction,
    )

    # Materialization with dbt
    print(
        "🔄 [DAGS] Trigger to materialize TikTok Ads ad insights with dbt..."
    )

    dbt_tiktok_ads(
        google_cloud_project=PROJECT,
        select="tag:mart,tag:ad",
    )