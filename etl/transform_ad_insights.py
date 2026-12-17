import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

def transform_ad_insights(
    df: pd.DataFrame
) -> pd.DataFrame:
    """
    Transform TikTok Ads ad insights
    ---
    Principles:
        1. Validate input DataFrame columns
        2. Convert metrics to numeric
        3. Use impressions for REACH result
        4. Derive date, year and month
        5. Drop raw stat_time_day column
    ---
    Returns:
        1. pandas.DataFrame:
            Enforced ad insights records
    """

    # Validate input
    print(
        "🔄 [TRANSFORM] Validating column(s) for "
        f"{len(df)} row(s) of TikTok Ads ad insights..."
    )

    if df.empty:

        raise ValueError(
            "❌ [TRANSFORM] Failed to validate column(s) for TikTok Ads ad insights due to empty input DataFrame."
        )

    required_cols = {
        "stat_time_day"
    }

    actual_cols = {
        str(col).strip()
        for col in df.columns
    }

    missing_cols = required_cols - actual_cols

    extra_cols = actual_cols - required_cols

    print(
        "✅ [TRANSFORM] Successfully validated DataFrame for TikTok Ads ad insights with "
        f"{df.shape} shape with total column(s) "
        f"{len(actual_cols)}/{len(required_cols)} total column including "
        f"{len(missing_cols)} missing column(s) and "
        f"{len(extra_cols)} extra column(s)."
    )

    if missing_cols:

        raise ValueError(
            "❌ [TRANSFORM] Failed to transform validated DataFrame for TikTok Ads ad insights due to missing required column(s) "
            f"{sorted(missing_cols)}"
        )

    df = df.copy()

    # Parse numeric metrics
    for col in [
        "impressions",
        "clicks",
        "spend",
        "result",
        "engaged_view_15s",
        "onsite_shopping",
        "offline_shopping_events",
        "complete_payment",
        "onsite_total_purchase",
        "purchase",
        "messaging_total_conversation_tiktok_direct_message",
    ]:

        if col in df.columns:

            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

            # Fix metric types so every monthly table has the same schema
            df[col] = df[col].astype("float64") if col == "spend" else df[col].round().astype("int64")

    # Use impressions as result for REACH because deduplicated reach cannot be summed
    if {
        "objective_type",
        "impressions",
        "result",
    }.issubset(df.columns):

        reach_mask = df["objective_type"] == "REACH"

        df.loc[reach_mask, "result"] = df.loc[reach_mask, "impressions"]

    # Parse date dimension
    if "stat_time_day" in df.columns:

        dt = pd.to_datetime(df["stat_time_day"], errors="coerce", utc=True)

        df["date"] = dt.dt.floor("D")

        df["year"] = dt.dt.year

        df["month"] = dt.dt.strftime("%Y-%m")

    # Add columns here when they are confirmed unnecessary
    df = df.drop(
        columns=[
            "stat_time_day"
        ],
        errors="ignore",
    )

    print(
        "✅ [TRANSFORM] Successfully transformed TikTok Ads ad insights with "
        f"{len(df)} row(s)."
    )

    return df