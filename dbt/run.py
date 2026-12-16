import os
import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import subprocess

def dbt_tiktok_ads(
    *,
    google_cloud_project: str,
    select: str,
) -> None:
    """
    DBT Execution for TikTok Ads
    ---
    Principles:
        1. Build dbt build command
        2. Run dbt inside dbt folder
        3. Stream dbt output to log
        4. Raise error on failed build
        5. Log successful dbt build
    ---
    Returns:
        None
    """

    cmd = [
        "dbt",
        "build",
        "--profiles-dir", ".",
        "--select", select,
        "--no-write-json",
    ]

    print(
        "🔄 [DBT] Executing dbt build for TikTok Ads "
        f"{select} to Google Cloud Project "
        f"{google_cloud_project}..."
    )

    try:

        process = subprocess.Popen(
            cmd,
            cwd="dbt",
            env=os.environ,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )

        for line in process.stdout:

            print(line, end="")

        process.wait()

    except Exception as e:

        raise RuntimeError(
            "❌ [DBT] Failed to execute dbt build for TikTok Ads "
            f"{select} to Google Cloud Project "
            f"{google_cloud_project} due to "
            f"{e}."
        ) from e

    if process.returncode != 0:

        raise RuntimeError(
            "❌ [DBT] Failed to execute dbt build for TikTok Ads "
            f"{select} to Google Cloud Project "
            f"{google_cloud_project} due to return code "
            f"{process.returncode}."
        )

    print(
        "✅ [DBT] Successfully executed dbt build for TikTok Ads "
        f"{select} to Google Cloud Project "
        f"{google_cloud_project}."
    )