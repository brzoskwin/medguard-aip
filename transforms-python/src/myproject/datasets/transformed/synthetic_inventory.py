"""TRANSFORMED: synthetic hospital stock, derived from hashes so reruns give identical numbers.

No public source lists what a hospital holds, so the demo generates it. Every row has
is_synthetic = true.
"""
from pyspark.sql import functions as F
from transforms.api import transform_df, Input, Output, Check
from transforms import expectations as E

from myproject import config as C


def h32(*cols):
    """Same number as myproject.logic.stock.h32: first 8 hex chars of sha256 read as base 16."""
    return F.conv(F.substring(F.sha2(F.concat_ws("|", *cols), 256), 1, 8), 16, 10).cast("long")


@transform_df(
    Output(C.TR_INVENTORY, checks=[
        Check(E.primary_key("site_drug_key"), "one row per site and drug", on_error="FAIL"),
        Check(E.col("units_on_hand").gt(0), "units > 0", on_error="FAIL"),
        Check(E.col("days_of_supply").gte(0), "days >= 0", on_error="FAIL"),
    ]),
    hospitals=Input(C.CLEAN_HOSPITALS),
    watchlist=Input(C.REF_WATCHLIST),
)
def compute(hospitals, watchlist):
    # Eligible hospitals with an emergency department, ordered by hash and cut to N.
    # The order looks random but is the same on every run.
    picked = (
        hospitals
        .filter(F.col("hospital_type").isin(list(C.HOSPITAL_TYPES))
                & F.col("has_emergency_services"))
        .withColumn("pick_rank", h32(F.col("facility_id"), F.lit("pick")))
        .orderBy("pick_rank").limit(C.INVENTORY_HOSPITAL_COUNT)
        .select("facility_id")
    )
    # every chosen hospital stocks every watchlist drug
    base = picked.crossJoin(watchlist.select("drug_id", "unit_cost_usd"))
    fid, did = F.col("facility_id"), F.col("drug_id")
    return (
        base
        # min + hash % span is a stable value from min to min + span - 1
        .withColumn("units_on_hand",
                    (F.lit(C.UNITS_MIN) + h32(fid, did, F.lit("units")) % C.UNITS_SPAN)
                    .cast("int"))
        .withColumn("daily_usage",
                    (F.lit(C.DAILY_USAGE_MIN) + h32(fid, did, F.lit("usage")) % C.DAILY_USAGE_SPAN)
                    .cast("int"))
        .withColumn("days_of_supply", (F.col("units_on_hand") / F.col("daily_usage")).cast("int"))
        .withColumn("site_drug_key", F.concat_ws("_", fid, did))   # primary key
        .withColumn("is_synthetic", F.lit(True))   # marks the stock as synthetic
    )
