import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

from plugins.google_bigquery import InternalGoogleBigqueryLoader

def load_campaign_metadata(
    *,
    df: pd.DataFrame,
    direction: str,
) -> None:
    """
    Load TikTok Ads campaign metadata
    ---
    Principles:
        1. Skip empty input DataFrame
        2. Set advertiser_id and campaign_id as key(s)
        3. Set cluster without partition
        4. Initialize Google BigQuery loader
        5. Upsert DataFrame into table
    ---
    Returns:
        None
    """

    if df.empty:

        print(
            "⚠️ [LOADER] Empty TikTok Ads campaign metadata then loading will be suspended."
        )

        return

    print(
        "🔄 [LOADER] Trigger to load TikTok Ads campaign metadata with "
        f"{len(df)} row(s) to Google BigQuery table "
        f"{direction}..."
    )

    loader = InternalGoogleBigqueryLoader()

    loader.load(
        df=df,
        direction=direction,
        mode="upsert",
        keys=[
            "advertiser_id",
            "campaign_id",
        ],
        partition=None,
        cluster=[
            "campaign_id"
        ],
    )