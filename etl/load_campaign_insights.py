import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

from plugins.google_bigquery import InternalGoogleBigqueryLoader

def load_campaign_insights(
    *,
    df: pd.DataFrame,
    direction: str,
) -> None:
    """
    Load TikTok Ads campaign insights
    ---
    Principles:
        1. Skip empty input DataFrame
        2. Set date as UPSERT key
        3. Set partition and cluster columns
        4. Initialize Google BigQuery loader
        5. Upsert DataFrame into table
    ---
    Returns:
        None
    """

    if df.empty:

        print(
            "⚠️ [LOADER] Empty TikTok Ads campaign insights then loading will be suspended."
        )

        return

    print(
        "🔄 [LOADER] Trigger to load TikTok Ads campaign insights with "
        f"{len(df)} row(s) to Google BigQuery table "
        f"{direction}..."
    )

    loader = InternalGoogleBigqueryLoader()

    loader.load(
        df=df,
        direction=direction,
        mode="upsert",
        keys=["date"],
        partition={
            "field": "date"
        },
        cluster=[
            "campaign_id"
        ],
    )