"""ONTOLOGY: one row per watchlist drug with alert and stock totals and a risk index.

Backs the DrugProduct object, the starting point of the app. The index weights are in config.py.
"""
from pyspark.sql import functions as F
from transforms.api import transform_df, Input, Output, Check
from transforms import expectations as E

from myproject import config as C

W = C.RISK_WEIGHTS


@transform_df(
    Output(C.ONT_DRUG_PRODUCT, checks=[
        Check(E.primary_key("drug_id"), "drug_id unique", on_error="FAIL"),
        Check(E.col("composite_risk_index").gte(0), "risk >= 0", on_error="FAIL"),
        Check(E.col("composite_risk_index").lte(100), "risk <= 100", on_error="FAIL"),
    ]),
    watchlist=Input(C.REF_WATCHLIST),
    alerts=Input(C.TR_SAFETY_ALERTS),
    stock=Input(C.ONT_HOSPITAL_STOCK),
)
def compute(watchlist, alerts, stock):
    # alerts per drug: total, Class I, highest severity, busiest 30 days
    a = alerts.groupBy("drug_id").agg(
        F.count("alert_id").alias("total_alerts"),
        F.sum(F.when(F.col("classification") == "Class I", 1).otherwise(0)).alias("class_1_alerts"),
        F.max("severity_score").alias("max_severity_score"),
        F.max("rolling_30d_alerts").alias("peak_30d_velocity"),
    )
    # stock per drug: units, value, hospitals holding it, hospitals running low
    s = stock.groupBy("drug_id").agg(
        F.sum("units_on_hand").alias("total_units_on_hand"),
        F.sum(F.col("units_on_hand") * F.col("unit_cost_usd")).alias("stock_value_usd"),
        F.countDistinct("facility_id").alias("stocking_hospitals"),
        F.sum(F.when(F.col("is_low_supply"), 1).otherwise(0)).alias("low_supply_sites"),
    )
    # Risk index: severity counts most. Class I alerts and low-stock sites add bonuses with a
    # cap each, so the total stays at 100 or below.
    risk = (F.col("max_severity_score") * W["severity"]
            + F.least(F.col("class_1_alerts") * W["class1_per_alert"], F.lit(W["class1_cap"]))
            + F.least(F.col("low_supply_sites") * W["site_per_hospital"], F.lit(W["site_cap"])))
    return (
        # start from the watchlist, so a drug without alerts or stock still gets a row
        watchlist.join(a, "drug_id", "left").join(s, "drug_id", "left")
        .fillna(0, subset=["total_alerts", "class_1_alerts", "max_severity_score",
                           "peak_30d_velocity", "total_units_on_hand", "stock_value_usd",
                           "stocking_hospitals", "low_supply_sites"])   # no data counts as zero
        .withColumn("composite_risk_index", F.round(risk, 2))
    )
