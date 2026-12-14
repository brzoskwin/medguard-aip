"""ONTOLOGY: stock per hospital and drug, with the hospital name, city, state and rating.

Backs the HospitalStock object, so the app can show a hospital name next to a stock number.
"""
from pyspark.sql import functions as F
from transforms.api import transform_df, Input, Output, Check
from transforms import expectations as E

from myproject import config as C


@transform_df(
    Output(C.ONT_HOSPITAL_STOCK, checks=[
        Check(E.primary_key("site_drug_key"), "site_drug_key unique", on_error="FAIL"),
        Check(E.col("facility_name").non_null(), "every site resolves to a CMS hospital",
              on_error="FAIL"),
    ]),
    inventory=Input(C.TR_INVENTORY),
    hospitals=Input(C.CLEAN_HOSPITALS),
)
def compute(inventory, hospitals):
    h = hospitals.select("facility_id", "facility_name", "city", "state", "overall_rating")
    return (
        # a left join keeps every stock row; the check above fails if a hospital is not found
        inventory.join(h, "facility_id", "left")
        .withColumn("is_low_supply", F.col("days_of_supply") < C.LOW_SUPPLY_DAYS)
    )
