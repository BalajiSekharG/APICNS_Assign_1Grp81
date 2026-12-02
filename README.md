# Cloud-based Data Science Pipeline – Telco Customer Churn

A cloud-orchestrated data science application built with **Python + Prefect Cloud**:

1. **Data pipeline** – ingestion, pre-processing, EDA and DataOps automation, scheduled every
   **2 minutes**, with all activity logged and visible on the **Prefect Cloud dashboard**.
2. **API access** – application details (flows, deployments, runs, task runs, logs, work pools,
   artifacts) retrieved through Prefect's **built-in REST API**, displayed, and tested with
   Postman/Newman and a Python test runner.

## Requirement mapping

| Assignment activity | Where it is implemented |
|---|---|
| 1.1 Business understanding | [Business problem](#11-business-understanding) below; run report artifact |
| 1.2 Data ingestion | `churn_pipeline/ingestion.py` – downloads the public Kaggle/IBM Telco Churn dataset (7,043 rows × 21 cols), validates schema and size |
| 1.3 Pre-processing | `churn_pipeline/preprocessing.py` – summary statistics, missing-value report, numeric imputation (median/mean/zero), data types, min-max / z-score normalization |
| 1.4 EDA | `churn_pipeline/eda.py` – Pearson/Spearman correlation, point-biserial & ANOVA (numeric vs churn), chi-square & Cramér's V (categorical), binning, label + one-hot encoding, Random Forest & mutual-information feature importance, 10 univariate/bivariate charts |
| 1.5 DataOps | `churn_pipeline/flows.py` (Prefect flow + 2 sub-flows + 18 tasks), `deploy.py` (schedule every 120 s), logs on Prefect Cloud + `logs/pipeline_activity.log`, artifacts (tables + markdown report) on the dashboard |
| 3.1 Retrieve app details via built-in APIs | `api_access/prefect_api.py` – Prefect REST client |
| 3.2 Display ≥ 4 details | `api_access/app_details.py` – flows, deployments + schedule, run statistics, recent/upcoming runs, task runs, work pools, artifacts, logs (console + `outputs/api/app_details.html`) |
| 3.3 API testing & documentation | `postman/` collection (17 requests, 50+ assertions incl. 201/404/422/401 checks), `api_access/api_tests.py` (writes `outputs/api/api_test_report.md` with sample requests/responses) |
| Notebook walkthrough (optional) | `notebooks/churn_analysis.ipynb` – step-by-step 1.1–1.5 and API access with inline tables/charts (same functions as the pipeline) |
| Report / video | `docs/REPORT_TEMPLATE.md`, `scripts/build_report.py` (generates a .docx draft), `docs/VIDEO_SCRIPT.md` |

## 1.1 Business understanding

A telecom operator loses about 26.5% of its customers (churn). Acquiring a new customer costs
much more than keeping an existing one. **Goal:** find which customer attributes drive churn
and how well churn can be predicted, so the retention team can target at-risk customers with
offers (e.g. contract upgrades, tech-support bundles).

**Dataset:** [Telco Customer Churn (Kaggle, blastchar)](https://www.kaggle.com/datasets/blastchar/telco-customer-churn),
originally published by IBM – 7,043 customers, 21 columns (demographics, services, account
information, `Churn` target). The pipeline downloads the same file from IBM's public GitHub
mirror so no Kaggle credentials are needed (override with `DATASET_URL`).

Key findings produced by the pipeline:
- Month-to-month contracts churn at ~43% vs ~3% for two-year contracts (Cramér's V 0.41).
- Customers in their first 12 months churn at ~47%; after 5 years only ~7%.
- Fiber-optic, no tech support, no online security and electronic-check payment raise churn.
- Random Forest reaches ~0.84 ROC-AUC; top features: tenure, month-to-month contract, total charges.

## Architecture

```
            Prefect Cloud (dashboard, scheduler, logs, artifacts, REST API)
                     ▲  schedule: every 120 s            ▲ REST API (Bearer API key)
                     │                                    │
  ┌──────────────────┴─────────────────────┐   ┌──────────┴─────────────────────┐
  │ telco-churn-data-pipeline (flow)       │   │ api_access/app_details.py      │
  │  ├─ preprocessing-pipeline (sub-flow)  │   │ api_access/api_tests.py        │
  │  │   ingest → validate → clean →       │   │ Postman / Newman collection    │
  │  │   summary stats → missing values →  │   └────────────────────────────────┘
  │  │   dtypes → impute → normalize → save│
  │  ├─ eda-pipeline (sub-flow)            │
  │  │   correlations → categorical assoc. │
  │  │   → binning → encoding → feature    │
  │  │   importance → uni/bivariate charts │
  │  └─ publish-run-report (artifact)      │
  └────────────────────────────────────────┘
     runs on: `python deploy.py` (served process) or a Prefect work pool
```

## Setup

Requires Python 3.10+.

```bash
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### Connect to Prefect Cloud

1. Create a free account at <https://app.prefect.cloud> and a workspace.
2. Create an API key: profile menu → **API keys** → **Create API key**.
3. Log in from the terminal (stores the API URL + key in your Prefect profile):

```bash
prefect cloud login -k <YOUR_API_KEY>
prefect config view                   # shows PREFECT_API_URL = https://api.prefect.cloud/api/accounts/.../workspaces/...
```

> No cloud account yet? Run a local Prefect server instead: `prefect server start` and
> `prefect config set PREFECT_API_URL=http://127.0.0.1:4200/api`. Everything works the same
> (except the invalid-API-key test, because a local server has no authentication).

## Run the pipeline

```bash
python run_pipeline.py                # one ad-hoc run (optional --imputation mean --normalization zscore)
python -m pytest -q                   # unit tests
jupyter notebook notebooks/churn_analysis.ipynb   # optional interactive walkthrough (pre-executed outputs included)
```

### Schedule it every 2 minutes (DataOps)

```bash
python deploy.py                      # registers deployment "churn-pipeline-every-2-min" and executes runs every 120 s
```

Keep this process running. In Prefect Cloud open **Deployments → churn-pipeline-every-2-min**
to see the schedule, **Runs** for the run timeline, a run's **Logs** tab for all activity
details, and **Artifacts** for the summary-statistics, missing-values, correlation,
feature-importance tables and the markdown run report.

Alternatives:
- `python deploy.py --cron "*/2 * * * *"` – cron schedule instead of an interval.
- `python deploy.py --work-pool my-managed-pool --source https://github.com/<you>/<repo>.git` –
  run on a Prefect Managed work pool (create one in **Work Pools → +** with type
  *Prefect Managed*) so no local process is needed. Push this repo to GitHub first.

Outputs of each run:
- `data/processed/` – clean, normalized and encoded datasets
- `outputs/plots/` – 10 charts (histograms, box plots, pie, count plots, correlation heat map, Cramér's V heat map, box plots by churn, scatter, churn rate by category/bin, feature importance)
- `outputs/reports/run_history.csv`, `latest_run_summary.json`
- `logs/pipeline_activity.log` – local copy of every flow/task log line

## API access

The client reads `PREFECT_API_URL` / `PREFECT_API_KEY` from the environment or from your Prefect profile.

```bash
python -m api_access.app_details              # display application details (console + outputs/api/app_details.html)
python -m api_access.app_details --trigger    # also start a flow run through the API
python -m api_access.api_tests                # status-code tests -> outputs/api/api_test_report.md
```

Endpoints used (relative to `PREFECT_API_URL`):

| Detail | Method & endpoint | Expected status |
|---|---|---|
| Flows | `POST /flows/filter`, `GET /flows/name/{name}`, `GET /flows/{id}` | 200 |
| Deployments | `POST /deployments/filter`, `GET /deployments/name/{flow}/{deployment}` | 200 |
| Schedule | `GET /deployments/{id}/schedules` | 200 |
| Flow runs | `POST /flow_runs/filter`, `GET /flow_runs/{id}`, `POST /flow_runs/count` | 200 |
| Task runs | `POST /task_runs/filter` | 200 |
| Logs | `POST /logs/filter` | 200 |
| Work pools | `POST /work_pools/filter` | 200 |
| Artifacts | `POST /artifacts/filter` | 200 |
| Trigger run | `POST /deployments/{id}/create_flow_run` | 201 |
| Not found | `GET /flows/{random-uuid}` | 404 |
| Invalid body | `POST /flow_runs/filter` with `{"limit": "abc"}` | 422 |
| Bad API key (Cloud) | any request with `Authorization: Bearer invalid-key` | 401 |

### Postman

1. Import `postman/prefect_api.postman_collection.json` and `postman/prefect_cloud.postman_environment.json`.
2. In the environment set `PREFECT_API_URL` (from `prefect config view`) and `PREFECT_API_KEY`.
3. Run the collection (Runner) – each request has tests for the status code, response time and JSON body. Take screenshots of requests/responses and the runner summary for the report.

CLI alternative: `npx newman run postman/prefect_api.postman_collection.json -e postman/prefect_cloud.postman_environment.json`

Curl example:

```bash
curl -s -X POST "$PREFECT_API_URL/deployments/filter" \
  -H "Authorization: Bearer $PREFECT_API_KEY" -H "Content-Type: application/json" -d '{"limit": 5}'
```

## Report and video

- `docs/REPORT_TEMPLATE.md` – section structure, screenshot checklist and contribution table.
- `python scripts/build_report.py --group-id <GROUPID>` – builds `<GROUPID>.docx` with the
  generated charts, run summary and API test results embedded; add your Prefect Cloud and Postman
  screenshots and the member contributions, then export to PDF if required.
- `docs/VIDEO_SCRIPT.md` – suggested flow for the demo video.

## Project structure

```
churn_pipeline/   config, ingestion, preprocessing, eda, Prefect flows
api_access/       Prefect REST client, app-details viewer, API test runner
postman/          Postman collection + environment (generated by scripts/build_postman.py)
scripts/          build_postman.py, build_report.py
tests/            pytest unit tests
docs/             report template, video script
notebooks/        churn_analysis.ipynb (generated by scripts/build_notebook.py)
run_pipeline.py   one-off run        deploy.py   scheduled deployment (every 2 min)
```
