import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

from concurrent.futures import ThreadPoolExecutor

from dags._dags_campaign_insights import dags_campaign_insights
from dags._dags_ad_insights import dags_ad_insights

def dags_tiktok_ads(
    *,
    access_token: str,
    advertiser_id: str,
    start_date: str,
    end_date: str,
    max_workers: int = 2,
) -> None:
    """
    DAG Orchestration for TikTok Ads
    ---
    Principles:
        1. Initialize thread pool executor
        2. Submit campaign insights DAG
        3. Submit ad insights DAG
        4. Wait for every DAG result
        5. Raise first DAG failure
    ---
    Returns:
        None
    """

    print(
        "🔄 [DAGS] Trigger to update TikTok Ads using ThreadPoolExecutor for advertiser_id "
        f"{advertiser_id} from "
        f"{start_date} to "
        f"{end_date} with max_workers "
        f"{max_workers}..."
    )

    with ThreadPoolExecutor(max_workers=max_workers) as executor:

        futures = [
            executor.submit(
                fn,
                access_token=access_token,
                advertiser_id=advertiser_id,
                start_date=start_date,
                end_date=end_date,
            )
            for fn in [
                dags_campaign_insights,
                dags_ad_insights,
            ]
        ]

        for future in futures:

            future.result()