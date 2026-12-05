# <GROUP ID> – Cloud-based Data Science Application: Telco Customer Churn

## Group members and contributions

| # | Name | ID | Contribution | % |
|---|---|---|---|---|
| 1 | | | Business understanding, data ingestion, dataset validation | |
| 2 | | | Pre-processing (statistics, missing values, imputation, normalization) | |
| 3 | | | EDA (correlations, binning, encoding, feature importance, charts) | |
| 4 | | | DataOps (Prefect flows, 2-minute schedule, dashboard), API access & testing, report/video | |

## 1. Business understanding (1.1)
Problem statement, why churn matters, objective, success criteria.

## 2. Data ingestion (1.2)
Dataset source (Kaggle link), size (7,043 rows × 21 columns), column description, validation result.
Screenshot: `ingest-data` / `validate-data` task logs.

## 3. Data pre-processing (1.3)
For each item paste the screenshot and 2–3 lines of explanation:
- Summary statistics (artifact `summary-statistics` / task log)
- Missing values (artifact `missing-values`: 11 blanks in TotalCharges)
- Imputation of numeric columns (median) – before/after counts
- Data types (task `display-data-types` log)
- Normalization (artifact `normalization`, min-max before/after)

## 4. Exploratory data analysis (1.4)
- Correlation coefficients (Pearson/Spearman heat map, point-biserial table)
- Categorical associations (chi-square, Cramér's V)
- Binning (tenure groups, charge bands, churn rate per bin)
- Encoding (label-encoded vs one-hot columns, 41 features)
- Feature importance (Random Forest + mutual information, ROC-AUC)
- Univariate charts (histograms, box plots, pie, count plots)
- Bivariate charts (box plots by churn, scatter, churn rate by category)
- Insights and business recommendations

## 5. DataOps (1.5)
Screenshots from Prefect Cloud:
- Deployment page showing schedule "every 2 minutes"
- Runs page / timeline with runs every 2 minutes
- Flow run graph (parent flow + preprocessing/eda sub-flows + tasks)
- Logs tab of a run
- Artifacts page (tables + markdown run report)
- Terminal running `python deploy.py`

## 6. API access (3.1, 3.2)
- Endpoints used (table from README)
- Output of `python -m api_access.app_details` (console and `app_details.html`) showing at least
  four details: flows, deployments + schedule, flow runs/statistics, task runs, work pools, artifacts, logs

## 7. API testing and documentation (3.3)
- Postman screenshots: request, response body, status code, test results for each request
- Collection runner summary (all tests passing)
- Negative tests: 404, 422, 401
- `outputs/api/api_test_report.md` table of status codes

## 8. Conclusion
Summary of results, limitations, future work (model deployment, alerting, data drift monitoring).

## Appendix
Repository structure, how to run, link to demo video.
