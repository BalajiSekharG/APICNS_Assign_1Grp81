"""Generate notebooks/churn_analysis.ipynb (interactive walkthrough of activities 1.1-1.4)."""
from pathlib import Path

import nbformat as nbf

md, code = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell
cells = [
    md("""# Telco Customer Churn – Data Pipeline Walkthrough

Interactive walkthrough of the pipeline steps that are automated in Prefect (`churn_pipeline/flows.py`).
The notebook calls the same functions as the scheduled pipeline, so results match the Prefect Cloud dashboard.

| Section | Assignment activity |
|---|---|
| 1 | 1.1 Business understanding |
| 2 | 1.2 Data ingestion |
| 3 | 1.3 Data pre-processing |
| 4 | 1.4 Exploratory data analysis |
| 5 | 1.5 DataOps (run the Prefect flow) |
| 6 | 3.x API access |"""),
    code("""import sys
from pathlib import Path

ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
sys.path.insert(0, str(ROOT))

import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns
from IPython.display import Image, display

from churn_pipeline import config, eda, ingestion, preprocessing

%matplotlib inline
pd.set_option("display.max_columns", 50)
sns.set_theme(style="whitegrid")"""),
    md("""## 1. Business understanding (1.1)

**Problem:** a telecom operator loses about a quarter of its customers every period (churn). Keeping a customer
is much cheaper than acquiring a new one.

**Objective:** identify the customer attributes that drive churn and measure how well churn can be predicted,
so the retention team can target at-risk customers with offers (contract upgrades, tech-support bundles, etc.).

**Success criteria:** a clean, analysis-ready dataset; quantified drivers of churn; a baseline model with good
discriminative power (ROC-AUC > 0.8); the whole process automated and monitored in the cloud."""),
    md("## 2. Data ingestion (1.2)\n\nSource: [Telco Customer Churn – Kaggle](https://www.kaggle.com/datasets/blastchar/telco-customer-churn) (IBM sample data)."),
    code("""raw, source = ingestion.load_raw_data()
print("Loaded from:", source)
print("Validation:", ingestion.validate_raw_data(raw))
raw.head()"""),
    md("## 3. Data pre-processing (1.3)\n\n### 3.1 Data types (raw)\n`TotalCharges` is stored as text in the raw file."),
    code("raw.dtypes.to_frame('dtype').T"),
    md("### 3.2 Cleaning\nConvert `TotalCharges` to numeric – blank strings (customers with tenure 0) become missing values."),
    code("""df = preprocessing.clean_raw_data(raw)
preprocessing.data_types_report(df)"""),
    md("### 3.3 Summary statistics"),
    code("""stats = preprocessing.summary_statistics(df)
display(stats["numeric"])
display(stats["categorical"])"""),
    md("### 3.4 Missing values"),
    code("""missing = preprocessing.missing_values_report(df)
print("Total missing values:", int(missing["missing_count"].sum()))
missing[missing["missing_count"] > 0]"""),
    code("""df[df["TotalCharges"].isna()][["customerID", "tenure", "MonthlyCharges", "TotalCharges", "Churn"]]"""),
    md("### 3.5 Imputing missing numeric values\nMedian is used because `TotalCharges` is right-skewed."),
    code("""df_imputed, details = preprocessing.impute_numeric(df, strategy="median")
print(details)
print("Missing after imputation:", int(df_imputed.isna().sum().sum()))"""),
    md("### 3.6 Normalization\nMin-max scaling to [0, 1] (z-score standardization is also available with `method=\"zscore\"`)."),
    code("""df_norm, comparison = preprocessing.normalize(df_imputed, method="minmax")
display(comparison)
df_norm[config.NUMERIC_COLUMNS].head()"""),
    code("""fig, axes = plt.subplots(1, 2, figsize=(12, 4))
sns.histplot(df_imputed["TotalCharges"], kde=True, ax=axes[0]).set_title("TotalCharges – original")
sns.histplot(df_norm["TotalCharges"], kde=True, ax=axes[1], color="darkorange").set_title("TotalCharges – min-max normalized")
plt.show()"""),
    md("## 4. Exploratory data analysis (1.4)\n\n### 4.1 Correlation coefficients (numeric features)"),
    code("""corr = eda.numeric_correlations(df_imputed)
display(corr["pearson"])
plt.figure(figsize=(7, 5))
sns.heatmap(corr["pearson"], annot=True, fmt=".2f", cmap="coolwarm", vmin=-1, vmax=1)
plt.title("Pearson correlation")
plt.show()"""),
    md("### 4.2 Numeric features vs churn (point-biserial correlation, ANOVA)"),
    code("eda.numeric_vs_target(df_imputed)"),
    md("### 4.3 Categorical features vs churn (chi-square, Cramér's V)"),
    code("""cat_vs_target = eda.categorical_vs_target(df_imputed)
display(cat_vs_target)
cat_vs_target["cramers_v"].sort_values().plot.barh(figsize=(8, 6), color="slateblue", title="Cramér's V with Churn")
plt.show()"""),
    code("""cat_matrix = eda.categorical_association_matrix(df_imputed)
plt.figure(figsize=(13, 10))
sns.heatmap(cat_matrix, cmap="YlGnBu", vmin=0, vmax=1)
plt.title("Cramér's V between categorical features")
plt.show()"""),
    md("### 4.4 Binning\n`tenure` into business bins, `MonthlyCharges` / `TotalCharges` into quartiles."),
    code("""binned, bin_summaries = eda.bin_features(df_imputed)
for name, table in bin_summaries.items():
    print(name)
    display(table)"""),
    md("### 4.5 Encoding\nBinary columns are label-encoded (No=0, Yes=1); multi-class columns are one-hot encoded."),
    code("""encoded, enc_info = eda.encode_features(df_imputed)
print("Label encoded:", enc_info["label_encoded"])
print("One-hot encoded:", enc_info["one_hot_encoded"])
print("Encoded shape:", encoded.shape)
encoded.head()"""),
    md("### 4.6 Feature importance\nRandom Forest importance and mutual information with the target."),
    code("""importance, metrics = eda.feature_importance(encoded)
print(metrics)
display(importance.head(15))
importance["rf_importance"].head(15).iloc[::-1].plot.barh(figsize=(9, 6), color="seagreen", title="Top 15 features (Random Forest)")
plt.show()"""),
    md("### 4.7 Univariate analysis"),
    code("""out_dir = config.PLOTS_DIR
for path in eda.plot_univariate(df_imputed, out_dir):
    display(Image(filename=str(path)))"""),
    md("### 4.8 Bivariate analysis"),
    code("""for path in eda.plot_bivariate(df_imputed, binned, corr["pearson"], cat_matrix, out_dir):
    display(Image(filename=str(path)))"""),
    md("""### 4.9 Key insights

- About **26.5%** of customers churn – the target is imbalanced.
- **Contract** is the strongest driver: month-to-month customers churn at ~43% vs ~3% on two-year contracts.
- **Tenure** has the strongest numeric correlation with churn (negative): ~47% churn in the first year, ~7% after 5 years.
- **Fiber optic**, **no tech support / online security** and **electronic check** payment are associated with higher churn.
- Higher monthly charges increase churn; `gender` and `PhoneService` have almost no relationship with churn.
- A Random Forest baseline reaches ~0.84 ROC-AUC.

**Recommendations:** incentivise longer contracts, onboard new customers carefully during the first 12 months,
bundle tech support / security with fiber plans, and promote automatic payment methods."""),
    md("""## 5. DataOps – run the automated Prefect flow (1.5)

The cell below runs the same steps as one Prefect flow run (logs and artifacts are sent to Prefect Cloud when you are
logged in with `prefect cloud login`). For the **every-2-minutes schedule**, run `python deploy.py` in a terminal."""),
    code("""from churn_pipeline.flows import churn_data_pipeline

summary = churn_data_pipeline()
summary"""),
    md("""## 6. API access (3.1 – 3.3)

Retrieve application details from Prefect's built-in REST API (requires `PREFECT_API_URL` / `PREFECT_API_KEY`,
set automatically by `prefect cloud login`)."""),
    code("""from api_access.app_details import collect_details
from api_access.prefect_api import PrefectAPI

api = PrefectAPI.from_settings()
details = collect_details(api, config.FLOW_NAME, config.DEPLOYMENT_NAME)
print("API:", details["api_url"])
display(pd.DataFrame(details["flows"]))
display(pd.DataFrame(details["deployments"]))
display(pd.Series(details["flow_run_stats"], name="count").to_frame())
display(pd.DataFrame(details["recent_flow_runs"]))
display(pd.DataFrame(details["work_pools"]))
display(pd.DataFrame(details["artifacts"]))"""),
    code("""from api_access.api_tests import run_tests

results = pd.DataFrame(run_tests(PrefectAPI.from_settings()))
results[["name", "method", "path", "expected", "actual", "passed", "elapsed_ms"]]"""),
]

nb = nbf.v4.new_notebook(cells=cells, metadata={
    "kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"},
    "language_info": {"name": "python"}})
out = Path(__file__).resolve().parent.parent / "notebooks" / "churn_analysis.ipynb"
out.parent.mkdir(exist_ok=True)
nbf.write(nb, out)
print("written", out)
