"""DataOps (activity 1.5): Prefect flows that automate pre-processing (1.3) and EDA (1.4).

Every task logs through Prefect's run logger, so all activity details appear on the
Prefect Cloud dashboard. Logs are also written to logs/pipeline_activity.log and a
run-history CSV, and key results are published as Prefect artifacts.
"""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler

import pandas as pd
from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from prefect.cache_policies import NO_CACHE
from prefect.runtime import flow_run

from . import config, eda, ingestion, preprocessing

TASK_OPTS = dict(cache_policy=NO_CACHE, log_prints=True)


def _setup_file_logging() -> None:
    config.ensure_dirs()
    log_file = config.LOG_DIR / "pipeline_activity.log"
    for name in ("prefect.flow_runs", "prefect.task_runs"):
        lg = logging.getLogger(name)
        if not any(getattr(h, "_churn_file", False) for h in lg.handlers):
            handler = RotatingFileHandler(log_file, maxBytes=5_000_000, backupCount=3)
            handler.setFormatter(logging.Formatter(
                "%(asctime)s | %(levelname)s | %(name)s | %(message)s"))
            handler._churn_file = True
            lg.addHandler(handler)


def _md_table(df: pd.DataFrame, max_rows: int = 40) -> str:
    return df.head(max_rows).to_markdown()


def _table_records(df: pd.DataFrame) -> list[dict]:
    return json.loads(df.reset_index().to_json(orient="records"))


# ======================= Ingestion tasks =======================

@task(name="ingest-data", retries=2, retry_delay_seconds=10, **TASK_OPTS)
def ingest_data(refresh: bool = False) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("Ingesting %s dataset (source: %s)", config.DATASET_NAME, config.DATASET_SOURCE)
    df, source = ingestion.load_raw_data(refresh=refresh)
    logger.info("Loaded %d rows x %d columns from %s", df.shape[0], df.shape[1], source)
    return df


@task(name="validate-data", **TASK_OPTS)
def validate_data(df: pd.DataFrame) -> dict:
    logger = get_run_logger()
    info = ingestion.validate_raw_data(df)
    logger.info("Validation passed: %s", info)
    return info


# ======================= Pre-processing tasks (1.3) =======================

@task(name="clean-data", **TASK_OPTS)
def clean_data(df: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()
    cleaned = preprocessing.clean_raw_data(df)
    logger.info("Cleaned data: TotalCharges coerced to numeric, whitespace stripped, %d duplicates removed",
                len(df) - len(cleaned))
    return cleaned


@task(name="summary-statistics", **TASK_OPTS)
def summary_statistics(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    logger = get_run_logger()
    stats = preprocessing.summary_statistics(df)
    logger.info("Numeric summary statistics:\n%s", stats["numeric"].to_string())
    logger.info("Categorical summary statistics:\n%s", stats["categorical"].to_string())
    create_table_artifact(key="summary-statistics", table=_table_records(stats["numeric"]),
                          description="Summary statistics of numeric columns")
    return stats


@task(name="check-missing-values", **TASK_OPTS)
def check_missing_values(df: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()
    report = preprocessing.missing_values_report(df)
    total = int(report["missing_count"].sum())
    logger.info("Total missing values: %d", total)
    logger.info("Missing values per column:\n%s", report[report["missing_count"] > 0].to_string() or "none")
    create_table_artifact(key="missing-values", table=_table_records(report),
                          description=f"Missing values per column (total={total})")
    return report


@task(name="display-data-types", **TASK_OPTS)
def display_data_types(df: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()
    report = preprocessing.data_types_report(df)
    logger.info("Data types:\n%s", report[["dtype", "n_unique"]].to_string())
    logger.info("Dtype counts: %s", df.dtypes.astype(str).value_counts().to_dict())
    return report


@task(name="impute-missing-numeric", **TASK_OPTS)
def impute_missing_numeric(df: pd.DataFrame, strategy: str) -> pd.DataFrame:
    logger = get_run_logger()
    imputed, details = preprocessing.impute_numeric(df, strategy=strategy)
    logger.info("Imputation details (%s): %s", strategy, details or "no missing numeric values")
    logger.info("Remaining missing numeric values: %d",
                int(imputed[preprocessing.numeric_columns(imputed)].isna().sum().sum()))
    return imputed


@task(name="normalize-data", **TASK_OPTS)
def normalize_data(df: pd.DataFrame, method: str) -> pd.DataFrame:
    logger = get_run_logger()
    normalized, comparison = preprocessing.normalize(df, method=method)
    logger.info("Normalization (%s) before/after:\n%s", method, comparison.to_string())
    create_table_artifact(key="normalization", table=_table_records(comparison),
                          description=f"{method} normalization of numeric columns")
    return normalized


@task(name="save-processed-data", **TASK_OPTS)
def save_processed_data(imputed: pd.DataFrame, normalized: pd.DataFrame) -> dict:
    logger = get_run_logger()
    config.PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    paths = {"clean_imputed": config.PROCESSED_DIR / "telco_churn_clean.csv",
             "normalized": config.PROCESSED_DIR / "telco_churn_normalized.csv"}
    imputed.to_csv(paths["clean_imputed"], index=False)
    normalized.to_csv(paths["normalized"], index=False)
    logger.info("Saved processed datasets: %s", {k: str(v) for k, v in paths.items()})
    return {k: str(v) for k, v in paths.items()}


# ======================= EDA tasks (1.4) =======================

@task(name="correlation-analysis", **TASK_OPTS)
def correlation_analysis(df: pd.DataFrame) -> dict:
    logger = get_run_logger()
    corr = eda.numeric_correlations(df)
    num_target = eda.numeric_vs_target(df)
    logger.info("Pearson correlation matrix:\n%s", corr["pearson"].to_string())
    logger.info("Spearman correlation matrix:\n%s", corr["spearman"].to_string())
    logger.info("Numeric features vs Churn (point-biserial / ANOVA):\n%s", num_target.to_string())
    create_table_artifact(key="numeric-correlations", table=_table_records(corr["pearson"]),
                          description="Pearson correlation coefficients")
    return {**corr, "numeric_vs_target": num_target}


@task(name="categorical-association", **TASK_OPTS)
def categorical_association(df: pd.DataFrame) -> dict:
    logger = get_run_logger()
    vs_target = eda.categorical_vs_target(df)
    matrix = eda.categorical_association_matrix(df)
    logger.info("Categorical features vs Churn (chi-square, Cramer's V):\n%s", vs_target.to_string())
    create_table_artifact(key="categorical-vs-churn", table=_table_records(vs_target),
                          description="Chi-square test and Cramer's V of categorical features vs Churn")
    return {"vs_target": vs_target, "matrix": matrix}


@task(name="binning", **TASK_OPTS)
def binning(df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    logger = get_run_logger()
    binned, summaries = eda.bin_features(df)
    for name, table in summaries.items():
        logger.info("Churn rate by %s:\n%s", name, table.to_string())
    return binned, summaries


@task(name="encoding", **TASK_OPTS)
def encoding(df: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()
    encoded, info = eda.encode_features(df)
    logger.info("Label-encoded columns: %s", info["label_encoded"])
    logger.info("One-hot encoded columns: %s", info["one_hot_encoded"])
    logger.info("Encoded feature matrix shape: %s", encoded.shape)
    encoded.to_csv(config.PROCESSED_DIR / "telco_churn_encoded.csv", index=False)
    return encoded


@task(name="feature-importance", **TASK_OPTS)
def feature_importance(encoded: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    logger = get_run_logger()
    importance, metrics = eda.feature_importance(encoded)
    logger.info("Model metrics: %s", metrics)
    logger.info("Top 10 features:\n%s", importance.head(10).to_string())
    create_table_artifact(key="feature-importance", table=_table_records(importance.head(20)),
                          description=f"Top 20 features (RF test AUC={metrics['test_roc_auc']})")
    return importance, metrics


@task(name="univariate-visualizations", **TASK_OPTS)
def univariate_visualizations(df: pd.DataFrame) -> list[str]:
    logger = get_run_logger()
    paths = eda.plot_univariate(df, config.PLOTS_DIR)
    logger.info("Saved %d univariate charts: %s", len(paths), [p.name for p in paths])
    return [str(p) for p in paths]


@task(name="bivariate-visualizations", **TASK_OPTS)
def bivariate_visualizations(df: pd.DataFrame, binned: pd.DataFrame, corr: pd.DataFrame,
                             cat_matrix: pd.DataFrame, importance: pd.DataFrame) -> list[str]:
    logger = get_run_logger()
    paths = eda.plot_bivariate(df, binned, corr, cat_matrix, config.PLOTS_DIR)
    paths.append(eda.plot_feature_importance(importance, config.PLOTS_DIR))
    logger.info("Saved %d bivariate charts: %s", len(paths), [p.name for p in paths])
    return [str(p) for p in paths]


# ======================= Flows =======================

@flow(name="preprocessing-pipeline", log_prints=True)
def preprocessing_pipeline(refresh_data: bool = False, imputation_strategy: str = "median",
                           normalization_method: str = "minmax") -> dict:
    raw = ingest_data(refresh=refresh_data)
    validation = validate_data(raw)
    cleaned = clean_data(raw)
    stats = summary_statistics(cleaned)
    missing = check_missing_values(cleaned)
    display_data_types(cleaned)
    imputed = impute_missing_numeric(cleaned, imputation_strategy)
    normalized = normalize_data(imputed, normalization_method)
    outputs = save_processed_data(imputed, normalized)
    return {"validation": validation, "clean": imputed, "normalized": normalized,
            "missing_total": int(missing["missing_count"].sum()), "stats": stats, "outputs": outputs}


@flow(name="eda-pipeline", log_prints=True)
def eda_pipeline(df: pd.DataFrame) -> dict:
    corr = correlation_analysis(df)
    cat = categorical_association(df)
    binned, bin_summaries = binning(df)
    encoded = encoding(df)
    importance, metrics = feature_importance(encoded)
    plots = univariate_visualizations(df)
    plots += bivariate_visualizations(df, binned, corr["pearson"], cat["matrix"], importance)
    return {"corr": corr, "cat": cat, "bins": bin_summaries, "importance": importance,
            "metrics": metrics, "plots": plots}


@task(name="publish-run-report", **TASK_OPTS)
def publish_run_report(pre: dict, eda_res: dict, started: float) -> dict:
    logger = get_run_logger()
    duration = round(time.time() - started, 2)
    top_features = eda_res["importance"].head(5).index.tolist()
    top_cat = eda_res["cat"]["vs_target"].head(5)
    summary = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "flow_run_name": flow_run.get_name() or "local",
        "rows": pre["validation"]["rows"],
        "columns": pre["validation"]["columns"],
        "missing_values_found": pre["missing_total"],
        "churn_rate": round(float((pre["clean"][config.TARGET] == "Yes").mean()), 4),
        "rf_test_auc": eda_res["metrics"]["test_roc_auc"],
        "rf_test_accuracy": eda_res["metrics"]["test_accuracy"],
        "top_features": ", ".join(top_features),
        "charts_generated": len(eda_res["plots"]),
        "duration_seconds": duration,
    }
    history = config.REPORTS_DIR / "run_history.csv"
    pd.DataFrame([summary]).to_csv(history, mode="a", header=not history.exists(), index=False)
    (config.REPORTS_DIR / "latest_run_summary.json").write_text(json.dumps(summary, indent=2))

    md = f"""# Telco Churn Data Pipeline - Run Report

**Run:** `{summary['flow_run_name']}` at {summary['timestamp_utc']} ({duration}s)

## Business problem
Predict and explain customer churn for a telecom operator so retention teams can target at-risk customers.

## Data
| Metric | Value |
|---|---|
| Rows | {summary['rows']} |
| Columns | {summary['columns']} |
| Missing values found (imputed) | {summary['missing_values_found']} |
| Churn rate | {summary['churn_rate']:.2%} |

## Summary statistics (numeric)
{_md_table(pre['stats']['numeric'])}

## Numeric correlation with churn
{_md_table(eda_res['corr']['numeric_vs_target'])}

## Strongest categorical associations with churn (Cramer's V)
{_md_table(top_cat)}

## Churn rate by tenure group (binning)
{_md_table(eda_res['bins']['tenure_group'])}

## Feature importance (Random Forest, test AUC = {summary['rf_test_auc']})
{_md_table(eda_res['importance'].head(10))}

## Charts generated
{chr(10).join('- ' + p.split('/')[-1] for p in eda_res['plots'])}
"""
    create_markdown_artifact(key="churn-pipeline-report", markdown=md,
                             description="Run report of the Telco churn data pipeline")
    logger.info("Run summary: %s", summary)
    return summary


@flow(name=config.FLOW_NAME, log_prints=True,
      description="Automated DataOps pipeline: ingestion, pre-processing and EDA of Telco churn data.")
def churn_data_pipeline(refresh_data: bool = False, imputation_strategy: str = "median",
                        normalization_method: str = "minmax") -> dict:
    _setup_file_logging()
    logger = get_run_logger()
    started = time.time()
    logger.info("Pipeline started (imputation=%s, normalization=%s, refresh=%s)",
                imputation_strategy, normalization_method, refresh_data)
    pre = preprocessing_pipeline(refresh_data, imputation_strategy, normalization_method)
    eda_res = eda_pipeline(pre["clean"])
    summary = publish_run_report(pre, eda_res, started)
    logger.info("Pipeline finished successfully in %.2fs", time.time() - started)
    return summary


if __name__ == "__main__":
    churn_data_pipeline()
