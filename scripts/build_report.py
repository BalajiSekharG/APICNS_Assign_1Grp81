"""Build a draft report (<GROUPID>.docx) from the pipeline outputs.

Embeds the generated charts, latest run summary and API test results. Add the Prefect Cloud and
Postman screenshots plus each member's contribution before submitting.

Usage: python scripts/build_report.py --group-id G12 [--screenshots docs/screenshots]
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from docx import Document
from docx.shared import Inches, Pt

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from churn_pipeline import config  # noqa: E402

CHART_CAPTIONS = {
    "univariate_numeric_histograms.png": "Univariate: distributions of tenure, MonthlyCharges and TotalCharges.",
    "univariate_numeric_boxplots.png": "Univariate: box plots of numeric features (no extreme outliers).",
    "univariate_target_pie.png": "Univariate: churn distribution – the target is imbalanced (~26.5% churn).",
    "univariate_categorical_counts.png": "Univariate: counts of key categorical features.",
    "bivariate_correlation_heatmap.png": "Bivariate: Pearson correlation – tenure is negatively correlated with churn.",
    "bivariate_categorical_cramers_v.png": "Bivariate: Cramer's V association between categorical features.",
    "bivariate_numeric_vs_churn_boxplots.png": "Bivariate: numeric features by churn – churners have short tenure and higher monthly charges.",
    "bivariate_tenure_vs_monthly_scatter.png": "Bivariate: tenure vs monthly charges coloured by churn.",
    "bivariate_churn_rate_by_category.png": "Bivariate: churn rate by contract, internet service, tenure group and charge band (binning).",
    "feature_importance.png": "Feature importance (Random Forest).",
}


def add_table(doc: Document, rows: list[dict]) -> None:
    if not rows:
        return
    table = doc.add_table(rows=1, cols=len(rows[0]))
    table.style = "Light Grid Accent 1"
    for cell, key in zip(table.rows[0].cells, rows[0]):
        cell.text = str(key)
    for row in rows:
        for cell, value in zip(table.add_row().cells, row.values()):
            cell.text = str(value)


def placeholder(doc: Document, text: str) -> None:
    p = doc.add_paragraph()
    run = p.add_run(f"[Insert screenshot: {text}]")
    run.italic = True


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--group-id", default="GROUPID")
    ap.add_argument("--screenshots", type=Path, help="Folder of PNG screenshots to append (sorted by name)")
    a = ap.parse_args()

    doc = Document()
    doc.styles["Normal"].font.size = Pt(10.5)
    doc.add_heading(f"{a.group_id} – Cloud-based Data Science Application: Telco Customer Churn", 0)

    doc.add_heading("Group members and contributions", 1)
    add_table(doc, [{"#": i, "Name": "", "ID": "", "Contribution": c, "%": ""} for i, c in enumerate([
        "Business understanding, data ingestion", "Pre-processing", "EDA and visualisation",
        "DataOps (Prefect Cloud), API access and testing"], 1)])

    doc.add_heading("1. Business understanding", 1)
    doc.add_paragraph(
        "A telecom operator loses about a quarter of its customers. The objective is to identify the drivers of "
        "churn and estimate how well churn can be predicted, so that retention campaigns target at-risk customers.")
    doc.add_heading("2. Data ingestion", 1)
    doc.add_paragraph(f"Dataset: {config.DATASET_NAME} ({config.DATASET_SOURCE}), downloaded from {config.DATASET_URL}.")

    summary_path = config.REPORTS_DIR / "latest_run_summary.json"
    if summary_path.exists():
        summary = json.loads(summary_path.read_text())
        doc.add_heading("Latest pipeline run summary", 2)
        add_table(doc, [{"Metric": k, "Value": v} for k, v in summary.items()])

    doc.add_heading("3. Data pre-processing", 1)
    for item in ["summary-statistics artifact", "missing-values artifact", "impute task log",
                 "display-data-types task log", "normalization artifact"]:
        placeholder(doc, item)

    doc.add_heading("4. Exploratory data analysis", 1)
    for name, caption in CHART_CAPTIONS.items():
        path = config.PLOTS_DIR / name
        if path.exists():
            doc.add_picture(str(path), width=Inches(6.2))
            doc.add_paragraph(caption)

    doc.add_heading("5. DataOps – Prefect Cloud", 1)
    for item in ["deployment schedule (every 2 minutes)", "runs timeline", "flow run graph", "run logs",
                 "artifacts page", "deploy.py terminal"]:
        placeholder(doc, item)

    doc.add_heading("6. API access", 1)
    details_path = config.OUTPUT_DIR / "api" / "app_details.json"
    if details_path.exists():
        details = json.loads(details_path.read_text())
        doc.add_paragraph(f"Retrieved from {details['api_url']} at {details['retrieved_at_utc']} UTC.")
        for title, key in [("Deployments", "deployments"), ("Flow run statistics", "flow_run_stats"),
                           ("Recent flow runs", "recent_flow_runs"), ("Work pools", "work_pools"),
                           ("Artifacts", "artifacts")]:
            doc.add_heading(title, 2)
            rows = details[key]
            add_table(doc, [{"Metric": k, "Value": v} for k, v in rows.items()] if isinstance(rows, dict) else rows)
    placeholder(doc, "app_details console output / app_details.html")

    doc.add_heading("7. API testing", 1)
    results_path = config.OUTPUT_DIR / "api" / "api_test_results.json"
    if results_path.exists():
        results = json.loads(results_path.read_text())
        add_table(doc, [{"Test": r["name"], "Method": r["method"], "Endpoint": r["path"],
                         "Expected": r["expected"], "Actual": r["actual"],
                         "Result": "PASS" if r["passed"] else "FAIL"} for r in results])
    for item in ["Postman request/response (200)", "Postman trigger run (201)", "Postman 404 / 422 / 401",
                 "Postman collection runner summary"]:
        placeholder(doc, item)

    if a.screenshots and a.screenshots.is_dir():
        doc.add_heading("Screenshots", 1)
        for img in sorted(a.screenshots.glob("*.png")):
            doc.add_picture(str(img), width=Inches(6.2))
            doc.add_paragraph(img.stem.replace("_", " "))

    doc.add_heading("8. Conclusion", 1)
    doc.add_paragraph("Summarise findings, limitations and future work.")

    out = config.PROJECT_ROOT / f"{a.group_id}.docx"
    doc.save(out)
    print(f"Saved {out}")


if __name__ == "__main__":
    main()
