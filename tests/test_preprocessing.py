import pytest

from churn_pipeline import ingestion, preprocessing


def test_validate_rejects_small_dataset(raw_df):
    with pytest.raises(ValueError):
        ingestion.validate_raw_data(raw_df, min_records=1000)
    assert ingestion.validate_raw_data(raw_df, min_records=100)["rows"] == len(raw_df)


def test_clean_converts_total_charges(raw_df):
    df = preprocessing.clean_raw_data(raw_df)
    assert df["TotalCharges"].dtype.kind == "f"
    assert df["TotalCharges"].isna().sum() == 5


def test_missing_report_and_imputation(raw_df):
    df = preprocessing.clean_raw_data(raw_df)
    assert preprocessing.missing_values_report(df).loc["TotalCharges", "missing_count"] == 5
    imputed, details = preprocessing.impute_numeric(df, "median")
    assert imputed.isna().sum().sum() == 0
    assert details["TotalCharges"]["imputed"] == 5


def test_summary_and_dtypes(raw_df):
    df = preprocessing.clean_raw_data(raw_df)
    stats = preprocessing.summary_statistics(df)
    assert {"mean", "std", "median", "skew"} <= set(stats["numeric"].columns)
    assert "Contract" in stats["categorical"].index
    assert preprocessing.data_types_report(df).loc["tenure", "dtype"].startswith("int")


@pytest.mark.parametrize("method", ["minmax", "zscore"])
def test_normalize(raw_df, method):
    df, _ = preprocessing.impute_numeric(preprocessing.clean_raw_data(raw_df))
    out, comparison = preprocessing.normalize(df, method=method)
    if method == "minmax":
        assert out["tenure"].min() == 0 and out["tenure"].max() == 1
    else:
        assert abs(out["tenure"].mean()) < 1e-9
    assert len(comparison) == 3
