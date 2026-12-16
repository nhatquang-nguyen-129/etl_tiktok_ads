# Authentication for TikTok Ads

## Purpose

- Authenticate Google Cloud client libraries (BigQuery, Secret Manager, dbt) with **Application Default Credentials** (ADC)
- Authenticate the **TikTok Business API v1.3** with a long-lived access token stored in Secret Manager
- Use a user account locally and a **service account** on Cloud Run

The `auth/` folder is intentionally empty: this pipeline needs no custom token generator.

---

## TikTok Business API access token

| Item | Value |
|---|---|
| Secret name | `{COMPANY}_secret_all_tiktok_token_access_user` (shared by all accounts of the company) |
| Secret version | `latest` |
| HTTP header | `Access-Token: <token>` |

- The token is sent only in the `Access-Token` header, never in the URL or the request body, and is never printed to logs.
- The TikTok developer app behind the token needs permission for every endpoint listed in [etl.md](etl.md). Creative extraction additionally needs **Creative Management → TikTok posts management → Read identity**; without it `identity/*` returns error code `40001`.
- After adding a scope to the app, the token must be re-authorized and the new value added as a new version of the secret.
- API error codes `40100` and `40101` are treated as an expired or invalid token: the DAG stops without retry.

The advertiser ID is stored in `{COMPANY}_secret_{DEPARTMENT}_tiktok_account_id_{ACCOUNT}` (version `latest`).

---

## Local setup

### Windows

- Install the Google Cloud SDK from https://cloud.google.com/sdk and verify it
```bash
gcloud --version
```

- Log in and create Application Default Credentials used by the BigQuery, Secret Manager and dbt clients
```bash
gcloud auth login
gcloud auth application-default login
```

- Set the quota project used for billing of ADC requests
```bash
gcloud auth application-default set-quota-project YOUR_GOOGLE_CLOUD_PROJECT_ID
```

- Verify the active accounts, accessible projects and ADC
```bash
gcloud auth list
gcloud projects list
gcloud auth application-default print-access-token
```

### macOS

- Install Homebrew, then add it to `PATH` on Apple Silicon
```bash
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
echo 'eval "$(/opt/homebrew/bin/brew shellenv)"' >> ~/.zprofile
eval "$(/opt/homebrew/bin/brew shellenv)"
```

- Install the Google Cloud SDK and verify it
```bash
brew install --cask google-cloud-sdk
gcloud --version
```

- Log in, create ADC and set the quota project
```bash
gcloud auth login
gcloud auth application-default login
gcloud auth application-default set-quota-project YOUR_GOOGLE_CLOUD_PROJECT_ID
```

- Verify the active accounts, accessible projects and ADC
```bash
gcloud auth list
gcloud projects list
gcloud auth application-default print-access-token
```

The local user needs the same BigQuery and Secret Manager permissions as the service account below.

---

## Cloud setup

### Required APIs

| API | Used by |
|---|---|
| Cloud Run Admin API | Cloud Run Job execution |
| Cloud Scheduler API | Scheduled triggers |
| Cloud Build API, Artifact Registry API | Building and storing the image (`cloudbuild.yaml`) |
| BigQuery API | Raw tables, dbt models |
| Secret Manager API | Advertiser ID and access token |

### Service account of the Cloud Run Job

| Role | Reason |
|---|---|
| BigQuery Data Editor | Create datasets and tables, delete and append rows |
| BigQuery Job User | Run load jobs, `DELETE` queries and dbt queries |
| Secret Manager Secret Accessor | Read the advertiser ID and access token secrets |

The Cloud Scheduler trigger needs an identity allowed to run the Job (for example the Cloud Run Invoker role on the Job).
