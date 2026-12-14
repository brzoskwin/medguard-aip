"""RAW: openFDA drug enforcement reports, loaded incrementally.

Each recall is stored as received, one JSON string per row, so a later change in parsing
does not need a new download. A run loads only the window since the previous run.
"""
import json
import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F, types as T
from transforms.api import transform, Output, incremental
from transforms.external.systems import external_systems, Source

from myproject import config as C
from myproject.logic import openfda as openfda_api, windows

# typed columns for the key and lineage; raw_json holds the payload
SCHEMA = T.StructType([
    T.StructField("recall_number", T.StringType(), False),
    T.StructField("report_date", T.StringType(), True),
    T.StructField("ingestion_ts", T.StringType(), False),
    T.StructField("batch_id", T.StringType(), False),       # all rows of one run
    T.StructField("window_start", T.StringType(), False),   # window requested by this run
    T.StructField("window_end", T.StringType(), False),
    T.StructField("raw_json", T.StringType(), False),
])


# external_systems provides the connection to the source.
# Raise semantic_version after a logic change to force one full rebuild.
@external_systems(openfda_source=Source(C.OPENFDA_SOURCE_RID))
@incremental(semantic_version=1)
@transform(output=Output(C.RAW_OPENFDA))
def compute(output, openfda_source, ctx):
    # watermark: newest report_date already stored; None on the first run
    prev_max = None
    if ctx.is_incremental:
        prev = output.dataframe("previous", schema=SCHEMA)
        prev_max = prev.agg(F.max("report_date")).collect()[0][0]

    now = datetime.now(timezone.utc)
    start, end = windows.compute_window(prev_max, now.date(), C.BACKFILL_DAYS, C.LOOKBACK_DAYS)

    conn = openfda_source.get_https_connection()
    records = openfda_api.fetch_window(
        conn.get_client().get, conn.url, start, end, C.SLICE_DAYS,
        page_size=C.PAGE_SIZE, max_records=C.MAX_RECORDS_PER_SLICE, retries=C.HTTP_RETRIES,
        backoff=C.HTTP_BACKOFF_SECONDS, timeout=C.HTTP_TIMEOUT_SECONDS)

    # Recalls without a number are skipped because it is the key downstream. The lookback
    # makes rows repeat between runs, and the clean layer keeps the newest copy. An incremental
    # output appends, so earlier rows are not rewritten.
    batch_id = uuid.uuid4().hex
    rows = [(r["recall_number"], r.get("report_date"), now.isoformat(), batch_id,
             windows.fmt(start), windows.fmt(end), json.dumps(r))
            for r in records if r.get("recall_number")]
    output.write_dataframe(ctx.spark_session.createDataFrame(rows, schema=SCHEMA))
