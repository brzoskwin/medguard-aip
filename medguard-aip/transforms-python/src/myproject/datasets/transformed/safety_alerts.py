"""TRANSFORMED: recalls linked to the watchlist and scored.

Adds the drug each recall concerns, a severity score, the lot number and the number of alerts
for the same drug in the last 30 days. Triage, the Ontology and the app read this table.
"""
import pandas as pd
from pyspark.sql import functions as F, types as T
from pyspark.sql.window import Window
from transforms.api import transform_df, Input, Output, Check
from transforms import expectations as E

from myproject import config as C
from myproject.logic import matching, severity

MATCH = T.StructType([T.StructField("drug_id", T.StringType()),
                      T.StructField("match_method", T.StringType())])


# The scoring rules are in myproject.logic, so tests cover them without Spark.
# A pandas UDF works on batches of rows, which is faster than a row-by-row UDF.
@F.pandas_udf(T.DoubleType())
def severity_udf(classification: pd.Series, reason: pd.Series) -> pd.Series:
    return pd.Series([severity.severity_score(c, r) for c, r in zip(classification, reason)],
                     dtype="float64")


@transform_df(
    Output(C.TR_SAFETY_ALERTS, checks=[
        Check(E.primary_key("alert_id"), "alert_id is unique", on_error="FAIL"),
        Check(E.col("severity_score").gte(0), "severity >= 0", on_error="FAIL"),
        Check(E.col("severity_score").lte(100), "severity <= 100", on_error="FAIL"),
        Check(E.col("drug_id").non_null(), "drug_id never null (UNMAPPED is explicit)",
              on_error="FAIL"),
    ]),
    recalls=Input(C.CLEAN_RECALLS),
    watchlist=Input(C.REF_WATCHLIST),
)
def compute(recalls, watchlist):
    # the watchlist is small: collect it and pass it to the UDF as a list
    wl = [{"drug_id": r["drug_id"], "ingredient": r["ingredient"]}
          for r in watchlist.select("drug_id", "ingredient").collect()]

    @F.udf(MATCH)
    def match_udf(generic, substance, description):
        drug_id, method = matching.match_drug(generic, substance, description, wl)
        return (drug_id, method)

    # Alerts for the same drug from 30 days before this row up to this row. A range window
    # needs a number, so unix_timestamp converts the date to seconds. Recalls without a drug
    # share the group UNMAPPED, so their count means nothing.
    velocity = (Window.partitionBy("drug_id").orderBy(F.unix_timestamp("report_date"))
                .rangeBetween(-C.VELOCITY_WINDOW_DAYS * 86400, 0))
    return (
        recalls
        .withColumn("m", match_udf("openfda_generic_name", "openfda_substance_name",
                                   "product_description"))
        .withColumn("drug_id", F.col("m.drug_id"))
        .withColumn("match_method", F.col("m.match_method")).drop("m")
        .withColumn("alert_id", F.col("recall_number"))   # the recall number is the alert id
        .withColumn("severity_score", severity_udf("classification", "reason_for_recall"))
        # the same pattern as in the Python tests
        .withColumn("extracted_lot", F.regexp_extract("lot_info", severity.LOT_REGEX, 1))
        .withColumn("rolling_30d_alerts", F.count("alert_id").over(velocity))
        .withColumn("triage_status", F.lit("OPEN"))   # every new alert starts as open
    )
