"""RAW: CMS Hospital General Information from the Provider Data Catalog API, reloaded each run.

It supplies the real hospital names, locations and ratings that the synthetic stock is
attached to.
"""
import json
from datetime import datetime, timezone

from pyspark.sql import types as T
from transforms.api import transform, Output
from transforms.external.systems import external_systems, Source

from myproject import config as C
from myproject.logic import cms

SCHEMA = T.StructType([
    T.StructField("facility_id", T.StringType(), False),
    T.StructField("ingestion_ts", T.StringType(), False),
    T.StructField("raw_json", T.StringType(), False),
])


@external_systems(cms_source=Source(C.CMS_SOURCE_RID))
@transform(output=Output(C.RAW_CMS))
def compute(output, cms_source, ctx):
    conn = cms_source.get_https_connection()
    records = cms.fetch_all(conn.get_client().get, conn.url, C.CMS_DATASET_ID, C.CMS_PAGE_SIZE,
                            C.HTTP_RETRIES, C.HTTP_BACKOFF_SECONDS, C.HTTP_TIMEOUT_SECONDS)
    now = datetime.now(timezone.utc).isoformat()
    # facility_id is the key downstream, so rows without it are skipped
    rows = [(r["facility_id"], now, json.dumps(r)) for r in records if r.get("facility_id")]
    output.write_dataframe(ctx.spark_session.createDataFrame(rows, schema=SCHEMA))
