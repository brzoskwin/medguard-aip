"""TRANSFORMED: one row per trial and watchlist drug.

When a drug is recalled, the medical board needs to know which running trials use it.
"""
from pyspark.sql import functions as F, types as T
from transforms.api import transform_df, Input, Output, Check
from transforms import expectations as E

from myproject import config as C
from myproject.logic import matching

MATCH = T.StructType([T.StructField("drug_id", T.StringType()),
                      T.StructField("match_method", T.StringType())])


@transform_df(
    Output(C.TR_TRIAL_MATCHES, checks=[
        Check(E.primary_key("trial_drug_key"), "one row per trial and drug", on_error="FAIL"),
        Check(E.col("drug_id").non_null(), "drug_id present", on_error="FAIL"),
    ]),
    trials=Input(C.CLEAN_TRIALS),
    watchlist=Input(C.REF_WATCHLIST),
)
def compute(trials, watchlist):
    wl = [{"drug_id": r["drug_id"], "ingredient": r["ingredient"]}
          for r in watchlist.select("drug_id", "ingredient").collect()]

    # trials have no structured drug field, so the match uses the intervention name
    @F.udf(MATCH)
    def match_udf(name):
        drug_id, method = matching.match_drug([], [], name, wl)
        return (drug_id, method)

    return (
        # one row per intervention; explode_outer keeps trials that list none
        trials.withColumn("iv", F.explode_outer("interventions"))
        .filter(F.col("iv.type") == "DRUG")   # only drug interventions
        .withColumn("m", match_udf(F.col("iv.name")))
        .withColumn("drug_id", F.col("m.drug_id"))
        .filter(F.col("drug_id") != matching.UNMAPPED)   # keep trials that match a watchlist drug
        .select("nct_id", "drug_id", "brief_title", "overall_status", "phases",
                "enrollment_count", "lead_sponsor")
        .dropDuplicates(["nct_id", "drug_id"])   # two interventions can name the same drug
        .withColumn("trial_drug_key", F.concat_ws("_", "nct_id", "drug_id"))   # primary key
    )
