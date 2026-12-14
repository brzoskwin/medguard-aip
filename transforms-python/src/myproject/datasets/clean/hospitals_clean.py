"""CLEAN: one typed row per hospital.

CMS delivers everything as text. This step renames the columns, turns the emergency flag into
a boolean and the rating into an integer.
"""
from pyspark.sql import functions as F, types as T
from pyspark.sql.window import Window
from transforms.api import transform_df, Input, Output, Check
from transforms import expectations as E

from myproject import config as C

FIELDS = ["facility_id", "facility_name", "address", "citytown", "state", "zip_code",
          "hospital_type", "hospital_ownership", "emergency_services", "hospital_overall_rating"]
SCHEMA = T.StructType([T.StructField(f, T.StringType()) for f in FIELDS])   # all text on input


@transform_df(
    Output(C.CLEAN_HOSPITALS, checks=[
        Check(E.primary_key("facility_id"), "facility_id is unique", on_error="FAIL"),
        Check(E.col("facility_name").non_null(), "name present", on_error="WARN"),
    ]),
    raw=Input(C.RAW_CMS),
)
def compute(raw):
    latest = Window.partitionBy("facility_id").orderBy(F.col("ingestion_ts").desc())
    p = F.col("j")
    return (
        raw.withColumn("j", F.from_json("raw_json", SCHEMA))
        .withColumn("rn", F.row_number().over(latest)).filter("rn = 1")   # newest copy per hospital
        .select(
            "facility_id",
            p["facility_name"].alias("facility_name"),
            p["address"].alias("address"),
            p["citytown"].alias("city"),
            p["state"].alias("state"),
            p["zip_code"].alias("zip_code"),
            p["hospital_type"].alias("hospital_type"),
            p["hospital_ownership"].alias("ownership"),
            (F.lower(p["emergency_services"]) == "yes").alias("has_emergency_services"),
            # a rating such as "Not Available" becomes null with Spark's default cast
            p["hospital_overall_rating"].cast("int").alias("overall_rating"),
        )
    )
