"""Run the pipeline once (ad hoc) - useful for testing before deploying the schedule."""
import argparse

from churn_pipeline.flows import churn_data_pipeline

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--refresh-data", action="store_true", help="Re-download the dataset")
    p.add_argument("--imputation", default="median", choices=["mean", "median", "zero"])
    p.add_argument("--normalization", default="minmax", choices=["minmax", "zscore"])
    a = p.parse_args()
    print(churn_data_pipeline(a.refresh_data, a.imputation, a.normalization))
