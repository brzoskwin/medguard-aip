"""RAW: ClinicalTrials.gov studies for each watchlist ingredient, reloaded in full each run.

A snapshot is enough: the list is small and trial status changes.
"""
import json
from datetime import datetime, timezone

from pyspark.sql import types as T
from transforms.api import transform, Input, Output
from transforms.external.systems import external_systems, Source

from myproject import config as C
from myproject.logic import ctgov

SCHEMA = T.StructType([
    T.StructField("nct_id", T.StringType(), False),
    T.StructField("ingredient_query", T.StringType(), False),   # ingredient that found the study
    T.StructField("ingestion_ts", T.StringType(), False),
    T.StructField("raw_json", T.StringType(), False),
])


@external_systems(ctgov_source=Source(C.CTGOV_SOURCE_RID))
@transform(output=Output(C.RAW_CTGOV), watchlist=Input(C.REF_WATCHLIST))
def compute(output, watchlist, ctgov_source, ctx):
    # the watchlist drives the search, so a new drug needs no code change
    ingredients = [r["ingredient"] for r in
                   watchlist.dataframe().select("ingredient").distinct().collect()]
    conn = ctgov_source.get_https_connection()
    get = conn.get_client().get
    now = datetime.now(timezone.utc).isoformat()
    rows = []
    for ing in sorted(ingredients):   # sorted for a stable order
        studies = ctgov.fetch_studies(get, conn.url, ing, C.CTGOV_STATUSES, C.CTGOV_PAGE_SIZE,
                                      C.CTGOV_MAX_PAGES, C.HTTP_RETRIES, C.HTTP_BACKOFF_SECONDS,
                                      C.HTTP_TIMEOUT_SECONDS)
        for s in studies:
            nct = s.get("protocolSection", {}).get("identificationModule", {}).get("nctId")
            if nct:   # a study without a trial id cannot be keyed, so it is skipped
                rows.append((nct, ing, now, json.dumps(s)))
    output.write_dataframe(ctx.spark_session.createDataFrame(rows, schema=SCHEMA))
