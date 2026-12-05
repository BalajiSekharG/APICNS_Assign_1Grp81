import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATASET_NAME = "Telco Customer Churn"
DATASET_SOURCE = "https://www.kaggle.com/datasets/blastchar/telco-customer-churn"
DATASET_URL = os.getenv(
    "DATASET_URL",
    "https://raw.githubusercontent.com/IBM/telco-customer-churn-on-icp4d/master/data/Telco-Customer-Churn.csv",
)

DATA_DIR = Path(os.getenv("DATA_DIR", PROJECT_ROOT / "data"))
RAW_DATA_PATH = DATA_DIR / "raw" / "telco_customer_churn.csv"
PROCESSED_DIR = DATA_DIR / "processed"
OUTPUT_DIR = Path(os.getenv("OUTPUT_DIR", PROJECT_ROOT / "outputs"))
PLOTS_DIR = OUTPUT_DIR / "plots"
REPORTS_DIR = OUTPUT_DIR / "reports"
LOG_DIR = Path(os.getenv("LOG_DIR", PROJECT_ROOT / "logs"))

ID_COLUMN = "customerID"
TARGET = "Churn"
NUMERIC_COLUMNS = ["tenure", "MonthlyCharges", "TotalCharges"]
MIN_RECORDS = 1000

FLOW_NAME = "telco-churn-data-pipeline"
DEPLOYMENT_NAME = "churn-pipeline-every-2-min"
SCHEDULE_INTERVAL_SECONDS = 120


def ensure_dirs() -> None:
    for d in (RAW_DATA_PATH.parent, PROCESSED_DIR, PLOTS_DIR, REPORTS_DIR, LOG_DIR):
        d.mkdir(parents=True, exist_ok=True)
