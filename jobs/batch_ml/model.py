"""Đặc trưng, chia train/test theo thời gian, Pipeline MLlib, CrossValidator và chỉ số.

Mọi bước tiền xử lý (điền thiếu, ghép vector, chuẩn hoá) nằm trong Pipeline nên chỉ fit trên train.
Chia train/test theo `feature_date` (các ngày muộn nhất làm test), không chia ngẫu nhiên.
"""

from __future__ import annotations

from datetime import date

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Đặc trưng thuần cấu trúc và hành vi chứng chỉ: không dựa vào luật nhãn.
BASE_NUMERIC = [
    "cert_cnt_1h", "cert_cnt_24h", "cert_cnt_7d", "subdomain_approx_cnt", "max_san_count",
    "max_label_count", "validity_days", "seen_age_days", "label_length", "hyphen_count",
    "digit_ratio", "label_entropy",
]  # fmt: skip
BASE_FLAGS = ["is_idn"]
# Đặc trưng chính là điều kiện của luật nhãn: mô hình dùng chúng sẽ bắt chước luật.
RULE_NUMERIC = ["brand_distance"]
RULE_FLAGS = ["has_confusables", "risky_tld"]
FEATURE_SETS = {"full": True, "no_rule_signals": False}


def with_derived(df: DataFrame) -> DataFrame:
    """Cột dẫn xuất: số từ khoá, có khớp thương hiệu; cột boolean thành 0/1."""
    out = df.withColumn("keyword_count", F.size(F.coalesce("keyword_hits", F.array())).cast("int"))
    out = out.withColumn("brand_matched", F.col("brand_match_kind").isNotNull().cast("int"))
    # NULL ở brand_distance nghĩa là không khớp mờ; Imputer sẽ lỗi nếu cả cột NULL trong một fold
    out = out.withColumn("brand_distance", F.coalesce(F.col("brand_distance"), F.lit(0)))
    for c in BASE_FLAGS + RULE_FLAGS:
        out = out.withColumn(c, F.coalesce(F.col(c).cast("int"), F.lit(0)))
    return out


def feature_columns(feature_set: str) -> list[str]:
    if feature_set not in FEATURE_SETS:
        raise ValueError(f"feature_set không hợp lệ: {feature_set!r}")
    cols = BASE_NUMERIC + BASE_FLAGS
    if FEATURE_SETS[feature_set]:
        cols = cols + RULE_NUMERIC + RULE_FLAGS + ["keyword_count", "brand_matched"]
    return cols


def time_split(df: DataFrame, test_dates: int = 1) -> tuple[DataFrame, DataFrame, list[date], str]:
    """Train = mọi ngày trước `test_dates` ngày muộn nhất; test = các ngày muộn nhất.

    Chỉ có một ngày đặc trưng thì không có thứ tự thời gian để chia: lùi về chia theo băm domain
    (khoảng 20% domain làm test, domain không xuất hiện ở cả hai tập). Chế độ trả về cuối cùng
    (`time` | `domain_hash`) phải được ghi cạnh chỉ số vì hai chế độ không so sánh được với nhau.
    """
    dates = sorted(r[0] for r in df.select("feature_date").distinct().collect())
    if len(dates) < 2:
        bucket = F.abs(F.hash("registered_domain")) % 5
        return df.where(bucket != 0), df.where(bucket == 0), dates, "domain_hash"
    test_dates = min(test_dates, len(dates) - 1)
    cutoff = dates[-test_dates]
    return (
        df.where(F.col("feature_date") < F.lit(cutoff)),
        df.where(F.col("feature_date") >= F.lit(cutoff)),
        dates[-test_dates:],
        "time",
    )


def build_pipeline(kind: str, feature_set: str) -> tuple[Pipeline, ParamGridBuilder]:
    cols = feature_columns(feature_set)
    imputer = Imputer(inputCols=cols, outputCols=[f"{c}_i" for c in cols], strategy="median")
    assembler = VectorAssembler(inputCols=[f"{c}_i" for c in cols], outputCol="raw_features")
    if kind == "lr":
        scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=False)
        clf = LogisticRegression(labelCol="y", featuresCol="features", maxIter=50)
        grid = ParamGridBuilder().addGrid(clf.regParam, [0.001, 0.01, 0.1]).build()
        return Pipeline(stages=[imputer, assembler, scaler, clf]), grid
    if kind == "gbt":
        clf = GBTClassifier(labelCol="y", featuresCol="raw_features", maxIter=30, seed=7)
        grid = ParamGridBuilder().addGrid(clf.maxDepth, [3, 5]).build()
        return Pipeline(stages=[imputer, assembler, clf]), grid
    raise ValueError(f"kind không hợp lệ: {kind!r}")


def fit_cv(train: DataFrame, kind: str, feature_set: str, folds: int = 3) -> PipelineModel:
    """CrossValidator theo PR-AUC; Pipeline (cả bước tiền xử lý) được fit lại trong từng fold."""
    pipe, grid = build_pipeline(kind, feature_set)
    cv = CrossValidator(
        estimator=pipe,
        estimatorParamMaps=grid,
        evaluator=BinaryClassificationEvaluator(labelCol="y", metricName="areaUnderPR"),
        numFolds=folds,
        seed=7,
        parallelism=1,
    )
    return cv.fit(train).bestModel


def with_probability(model: PipelineModel, df: DataFrame) -> DataFrame:
    scored = model.transform(df)
    return scored.withColumn("prob", vector_to_array("probability")[1])


def evaluate(model: PipelineModel, test: DataFrame, threshold: float = 0.5, k: int = 50) -> dict:
    scored = with_probability(model, test).select("y", "prob").cache()
    ev = BinaryClassificationEvaluator(labelCol="y", rawPredictionCol="rawPrediction")
    n = scored.count()
    pos = scored.where("y = 1").count()
    pred = F.col("prob") >= threshold
    tp = scored.where(pred & (F.col("y") == 1)).count()
    fp = scored.where(pred & (F.col("y") == 0)).count()
    fn = scored.where(~pred & (F.col("y") == 1)).count()
    out = {"n_test": n, "n_positive": pos, "threshold": threshold, "tp": tp, "fp": fp, "fn": fn}
    out["precision"] = tp / (tp + fp) if tp + fp else None
    out["recall"] = tp / (tp + fn) if tp + fn else None
    if 0 < pos < n:
        sc = with_probability(model, test)
        out["auc_roc"] = ev.setMetricName("areaUnderROC").evaluate(sc)
        out["auc_pr"] = ev.setMetricName("areaUnderPR").evaluate(sc)
    else:
        out["auc_roc"] = out["auc_pr"] = None  # test chỉ có một lớp: không tính được
    top = scored.orderBy(F.col("prob").desc()).limit(min(k, n)).agg(F.sum("y")).first()[0] or 0
    out["precision_at_k"] = top / min(k, n) if n else None
    out["k"] = min(k, n)
    scored.unpersist()
    return out
