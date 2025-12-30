# StravaFabric

This repo contains Microsoft Fabric assets (Lakehouse, Notebooks, Data Pipeline, Semantic Models, and a Report) to ingest Strava activities, model them, and visualize summaries.

## Table of Contents
- Prerequisites (#prerequisites)
- Strava API Setup (#strava-api-setup)
	- Get Authorization Code (#get-authorization-code)
	- Exchange Code for Refresh Token (#exchange-code-for-refresh-token)
- Configure Secrets in Fabric (#configure-secrets-in-fabric)
- Data Flow (#data-flow)
- Run Options (#run-options)
	- Option A: Run Notebooks Manually (#option-a-run-notebooks-manually)
	- Option B: Run the Data Pipeline (#option-b-run-the-data-pipeline)
- Load a Fabric Workspace from GitHub (#load-a-fabric-workspace-from-github)
- Semantic Model and Report (#semantic-model-and-report)
- Tips & Limits (#tips--limits)
- Troubleshooting (#troubleshooting)
- Next Steps (#next-steps)

The quickest way to get this running is:

1) Create a Strava API application and obtain credentials
2) Exchange the initial authorization code for a long‑lived refresh token
3) Configure secrets/environment in Fabric
4) Run the notebooks or the pipeline to load Bronze → Silver → Gold
5) Refresh the Semantic Model and open the report

## Prerequisites
- Strava account
- Microsoft Fabric workspace with Lakehouse enabled
- Ability to create Fabric secrets (or set environment variables)
- Optional: Postman or `curl` for the OAuth exchange

## Strava API Setup
Follow Strava’s official “Getting Started” guide for OAuth and app creation:
https://developers.strava.com/docs/getting-started/

Key steps (summarized):
- Create an app: https://www.strava.com/settings/api
- Note your values: Client ID, Client Secret
- Set Authorization Callback Domain (for local testing you can use `localhost`)

### Get Authorization Code
Open this URL in your browser after replacing placeholders:

```
http://www.strava.com/oauth/authorize?client_id=YOUR_CLIENT_ID&response_type=code&redirect_uri=http://localhost/exchange_token&approval_prompt=force&scope=read,activity:read_all
```

Authorize, then copy the `code` param from the redirected URL.

### Exchange Code for Refresh Token
Use `curl` to exchange the code for tokens (access tokens expire, refresh token is long‑lived):

```bash
curl -X POST https://www.strava.com/oauth/token \
	-F client_id=YOUR_CLIENT_ID \
	-F client_secret=YOUR_CLIENT_SECRET \
	-F code=AUTHORIZATION_CODE \
	-F grant_type=authorization_code
```

From the JSON response, save the `refresh_token` (and keep Client ID/Secret confidential).

## Configure Secrets in Fabric
The Load notebooks expect these variables:
- `STRAVA_CLIENT_ID`
- `STRAVA_CLIENT_SECRET`
- `STRAVA_REFRESH_TOKEN`

Recommended: store them as Fabric secrets and reference as environment variables for the notebook runtime.

See [LoadData.Notebook/notebook-content.py](LoadData.Notebook/notebook-content.py) — it reads these via `os.getenv(...)` and calls Strava’s API to ingest activities.

You will also need your Athlete ID and if need be a second Strava app for optional additional athlete ingestion in [LoadDataTraci.Notebook/notebook-content.py](LoadDataTraci.Notebook/notebook-content.py).

## Data Flow
- Bronze: Raw Strava activity pages saved into `bronze_strava_activities`
- Silver: Cleaned/merged activities in `silver_strava_activities`
- Gold: Aggregations for monthly/weekly/yearly summaries consumed by the Semantic Model

## Run Options

### Option A: Run Notebooks Manually
Run notebooks in order:
- [LoadDataTraci.Notebook/notebook-content.py](LoadDataTraci.Notebook/notebook-content.py) (optional for additional athlete)
- [LoadData.Notebook/notebook-content.py](LoadData.Notebook/notebook-content.py) (ingest activities → Bronze)
- [SIlver.Notebook/notebook-content.py](SIlver.Notebook/notebook-content.py) (transform → Silver)
- [GoldLayerLoad.Notebook/notebook-content.py](GoldLayerLoad.Notebook/notebook-content.py) (aggregate → Gold)

Ensure your Lakehouse is attached; the notebooks reference tables like `bronze_strava_activities` and `silver_strava_activities`.

### Option B: Run the Data Pipeline
Use the pipeline to orchestrate the run end‑to‑end:
- [Strava.DataPipeline/pipeline-content.json](Strava.DataPipeline/pipeline-content.json)

Order of activities (as defined):
1. Load Traci Data
2. Load Rob and Merge Silver
3. SilverLoad
4. Gold Load
5. Refresh Semantic Model

## Load a Fabric Workspace from GitHub

You can connect a Microsoft Fabric workspace directly to this GitHub repo and pull items into the workspace using Fabric’s Git integration.

### Prerequisites
- A Fabric workspace where you have Admin/Member rights
- A GitHub account with access to the repo (PublicStravaFabric)
- Optional: GitHub Personal Access Token (PAT) if your org requires it

### Connect Workspace to GitHub
1. In Fabric, open your workspace and go to Workspace settings → Git integration.
2. Choose Provider: GitHub.
3. Sign in and authorize Fabric to access your GitHub.
4. Select Organization/Owner: `SQLDBAWithABeard`, Repository: `PublicStravaFabric`, Branch: `main`.
5. Set Root folder to `/` (this repo uses Fabric item packaging: `.Notebook`, `.Lakehouse`, `.SemanticModel`, `.Report`, `.DataPipeline`).
6. Save the connection.

### Pull Items into Fabric
Once connected:
- Use “Get latest” in the workspace to pull changes from `main` into Fabric.
- Fabric recognizes the item folders and will create/update the corresponding artifacts:
	- Lakehouse: [Strava_Lakehouse.Lakehouse](Strava_Lakehouse.Lakehouse)
	- Notebooks: [LoadData.Notebook](LoadData.Notebook), [SIlver.Notebook](SIlver.Notebook), [GoldLayerLoad.Notebook](GoldLayerLoad.Notebook), [LoadDataTraci.Notebook](LoadDataTraci.Notebook), [BackFill Data.Notebook](BackFill%20Data.Notebook)
	- Data Pipeline: [Strava.DataPipeline](Strava.DataPipeline)
	- Semantic Models: [Strava_SM.SemanticModel](Strava_SM.SemanticModel), [StravaFestive.SemanticModel](StravaFestive.SemanticModel)
	- Report: [StravaFestive.Report](StravaFestive.Report)

### Keep Workspace and Repo in Sync
- Pull from repo: use “Get latest”.
- Push workspace changes: use “Commit” to create a commit in `main` (or a branch if configured).
- Recommended workflow: PRs in GitHub → “Get latest” in Fabric → validate → commit back from Fabric when making minor workspace edits.

### Notes
- Ensure your Fabric capacity/licensing allows Git integration.
- If importing into a new workspace, connect Git first, then “Get latest” to materialize items.
- Secrets/credentials are not stored in the repo; set them in Fabric after import (see “Configure Secrets in Fabric”).

## Semantic Model and Report
- Semantic Model: [Strava_SM.SemanticModel](Strava_SM.SemanticModel) and [StravaFestive.SemanticModel](StravaFestive.SemanticModel)
- Report: [StravaFestive.Report](StravaFestive.Report)

After the Gold layer is updated, refresh the semantic model (the pipeline includes a refresh activity) and open the report.

## Tips & Limits
- Strava rate limits: ~200 requests per 15 minutes and ~2,000 per day per app.
- Webhooks are recommended to avoid polling and to detect deauthorization: https://developers.strava.com/docs/webhooks
- Never commit or share Client Secret, access tokens, refresh tokens.

## Troubleshooting
- 401/403: Recheck scopes (`activity:read_all` is required for full activity history) and token freshness.
- 429 (rate limit): Back off and retry; the loader already includes simple backoff.
- Empty Bronze: Confirm `STRAVA_*` vars are set and the athlete has activities.

## Next Steps
- Parameterize athlete selection and scopes if you plan to ingest multiple users.
- Add Fabric credentials/secrets binding guidance specific to your workspace governance.