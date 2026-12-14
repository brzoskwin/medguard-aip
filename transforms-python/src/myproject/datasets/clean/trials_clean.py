"""CLEAN: one typed row per study.

Interventions stay an array, because one trial can test several drugs. The next layer splits
them into one row per trial and drug.
"""
from pyspark.sql import functions as F, types as T
from pyspark.sql.window import Window
from transforms.api import transform_df, Input, Output, Check
from transforms import expectations as E

from myproject import config as C

# only the parts of the study document we use
INTERVENTION = T.StructType([T.StructField("name", T.StringType()),
                             T.StructField("type", T.StringType())])
STUDY = T.StructType([T.StructField("protocolSection", T.StructType([
    T.StructField("identificationModule", T.StructType([
        T.StructField("nctId", T.StringType()), T.StructField("briefTitle", T.StringType())])),
    T.StructField("statusModule", T.StructType([T.StructField("overallStatus", T.StringType())])),
    T.StructField("designModule", T.StructType([
        T.StructField("phases", T.ArrayType(T.StringType())),
        T.StructField("enrollmentInfo", T.StructType([T.StructField("count", T.IntegerType())]))])),
    T.StructField("sponsorCollaboratorsModule", T.StructType([
        T.StructField("leadSponsor", T.StructType([T.StructField("name", T.StringType())]))])),
    T.StructField("armsInterventionsModule", T.StructType([
        T.StructField("interventions", T.ArrayType(INTERVENTION))])),
]))])


@transform_df(
    Output(C.CLEAN_TRIALS, checks=[
        Check(E.primary_key("nct_id"), "nct_id is unique", on_error="FAIL"),
        Check(E.col("enrollment_count").gte(0), "enrollment >= 0", on_error="WARN"),
    ]),
    raw=Input(C.RAW_CTGOV),
)
def compute(raw):
    p = F.col("j.protocolSection")
    # a trial found by several ingredients appears more than once; keep the newest copy
    latest = Window.partitionBy("nct_id").orderBy(F.col("ingestion_ts").desc())
    return (
        raw.withColumn("j", F.from_json("raw_json", STUDY))
        .withColumn("rn", F.row_number().over(latest)).filter("rn = 1")
        .select(
            "nct_id",
            p["identificationModule"]["briefTitle"].alias("brief_title"),
            p["statusModule"]["overallStatus"].alias("overall_status"),
            F.concat_ws(", ", p["designModule"]["phases"]).alias("phases"),   # array to text
            # a missing enrollment becomes 0, so the check and the sums never see a null
            F.coalesce(p["designModule"]["enrollmentInfo"]["count"],
                       F.lit(0)).alias("enrollment_count"),
            p["sponsorCollaboratorsModule"]["leadSponsor"]["name"].alias("lead_sponsor"),
            p["armsInterventionsModule"]["interventions"].alias("interventions"),
        )
    )
