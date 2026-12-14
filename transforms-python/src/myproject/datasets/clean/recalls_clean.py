"""CLEAN: one typed row per recall_number.

Parses the raw JSON into columns. The lookback loads some recalls more than once, so only the
newest copy is kept.
"""
from pyspark.sql import functions as F, types as T
from pyspark.sql.window import Window
from transforms.api import transform_df, Input, Output, Check
from transforms import expectations as E

from myproject import config as C

# Only the fields we use. from_json ignores the rest and returns null for missing ones.
OPENFDA = T.StructType([
    T.StructField("generic_name", T.ArrayType(T.StringType())),
    T.StructField("substance_name", T.ArrayType(T.StringType())),
    T.StructField("brand_name", T.ArrayType(T.StringType())),
    T.StructField("rxcui", T.ArrayType(T.StringType())),
    T.StructField("product_ndc", T.ArrayType(T.StringType())),
])
ENFORCEMENT = T.StructType([
    T.StructField("recall_number", T.StringType()),
    T.StructField("classification", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("recalling_firm", T.StringType()),
    T.StructField("product_description", T.StringType()),
    T.StructField("reason_for_recall", T.StringType()),
    T.StructField("report_date", T.StringType()),
    T.StructField("recall_initiation_date", T.StringType()),
    T.StructField("termination_date", T.StringType()),
    T.StructField("code_info", T.StringType()),
    T.StructField("openfda", OPENFDA),
])


# A failed FAIL check stops the build before the next layer reads the data. WARN only reports.
@transform_df(
    Output(C.CLEAN_RECALLS, checks=[
        Check(E.primary_key("recall_number"), "recall_number is unique", on_error="FAIL"),
        Check(E.col("report_date").non_null(), "report_date parsed", on_error="FAIL"),
        Check(E.col("classification").non_null(), "classification present", on_error="WARN"),
    ]),
    raw=Input(C.RAW_OPENFDA),
)
def compute(raw):
    parsed = raw.withColumn("p", F.from_json("raw_json", ENFORCEMENT))
    # a recall can appear in several runs; rank its copies, newest first
    latest = Window.partitionBy("recall_number").orderBy(
        F.col("ingestion_ts").desc(), F.col("batch_id").desc())
    return (
        parsed.withColumn("rn", F.row_number().over(latest)).filter("rn = 1")   # newest copy
        .select(
            "recall_number",
            F.col("p.classification").alias("classification"),
            F.col("p.status").alias("fda_status"),
            F.col("p.recalling_firm").alias("recalling_firm"),
            F.col("p.product_description").alias("product_description"),
            F.col("p.reason_for_recall").alias("reason_for_recall"),
            # dates arrive as yyyyMMdd
            F.to_date("p.report_date", "yyyyMMdd").alias("report_date"),
            F.to_date("p.recall_initiation_date", "yyyyMMdd").alias("initiation_date"),
            F.to_date("p.termination_date", "yyyyMMdd").alias("termination_date"),
            F.col("p.code_info").alias("lot_info"),
            F.col("p.openfda.generic_name").alias("openfda_generic_name"),
            F.col("p.openfda.substance_name").alias("openfda_substance_name"),
            "ingestion_ts",
        )
    )
