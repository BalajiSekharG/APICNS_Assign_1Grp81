from churn_pipeline import eda, preprocessing


def _prepared(raw_df):
    df, _ = preprocessing.impute_numeric(preprocessing.clean_raw_data(raw_df))
    return df


def test_correlations(raw_df):
    df = _prepared(raw_df)
    corr = eda.numeric_correlations(df)
    assert corr["pearson"].loc["tenure", "Churn_flag"] < 0
    assert set(eda.numeric_vs_target(df).columns) >= {"point_biserial_r", "anova_F"}
    cat = eda.categorical_vs_target(df)
    assert cat["cramers_v"].between(0, 1).all()


def test_binning_and_encoding(raw_df):
    df = _prepared(raw_df)
    binned, summaries = eda.bin_features(df)
    assert binned["tenure_group"].notna().all()
    assert summaries["tenure_group"]["customers"].sum() == len(df)
    encoded, info = eda.encode_features(df)
    assert "Contract" in info["one_hot_encoded"] and "Churn" in info["label_encoded"]
    assert encoded.select_dtypes(exclude="number").empty


def test_feature_importance_and_plots(raw_df, tmp_path):
    df = _prepared(raw_df)
    encoded, _ = eda.encode_features(df)
    importance, metrics = eda.feature_importance(encoded)
    assert importance.index[0] in {"tenure", "TotalCharges"}
    assert 0.5 < metrics["test_roc_auc"] <= 1
    binned, _ = eda.bin_features(df)
    paths = eda.plot_univariate(df, tmp_path)
    paths += eda.plot_bivariate(df, binned, eda.numeric_correlations(df)["pearson"],
                                eda.categorical_association_matrix(df), tmp_path)
    paths.append(eda.plot_feature_importance(importance, tmp_path))
    assert all(p.exists() and p.stat().st_size > 0 for p in paths)
