"""Everything you may need to edit lives here: one project path and three source RIDs.

No other file contains a path, a RID or a calendar date, and a test fails if one appears.
"""

# Project location. Copy it from Compass (Copy path on the project). The folders ref, raw,
# clean, transformed and ontology from stage 00 must exist below it.
PROJECT_ROOT = "/YOUR_SPACE/MedGuard"

# Source RIDs, from Data Connection > source > Overview. Code refers to a source by RID
# because the RID does not change when the source is renamed.
OPENFDA_SOURCE_RID = "ri.magritte..source.REPLACE_OPENFDA"
CTGOV_SOURCE_RID = "ri.magritte..source.REPLACE_CTGOV"
CMS_SOURCE_RID = "ri.magritte..source.REPLACE_CMS"


def _p(layer: str, name: str) -> str:
    return f"{PROJECT_ROOT}/{layer}/{name}"


# Dataset paths. Data flows ref and raw -> clean -> transformed -> ontology.
REF_WATCHLIST = _p("ref", "monitored_ingredients")          # uploaded by hand

RAW_OPENFDA = _p("raw", "openfda_recalls_raw")
RAW_CTGOV = _p("raw", "ctgov_studies_raw")
RAW_CMS = _p("raw", "cms_hospitals_raw")

CLEAN_RECALLS = _p("clean", "recalls_clean")
CLEAN_TRIALS = _p("clean", "trials_clean")
CLEAN_HOSPITALS = _p("clean", "hospitals_clean")

TR_SAFETY_ALERTS = _p("transformed", "safety_alerts")
TR_TRIAL_MATCHES = _p("transformed", "trial_matches")
TR_INVENTORY = _p("transformed", "synthetic_inventory")

ONT_DRUG_PRODUCT = _p("ontology", "drug_product")
ONT_HOSPITAL_STOCK = _p("ontology", "hospital_stock")

# Ingestion windows. They are always relative to the day the job runs.
BACKFILL_DAYS = 365       # first run: how far back to load
LOOKBACK_DAYS = 30        # later runs re-read this many days, because FDA updates old recalls
SLICE_DAYS = 31           # days covered by one API query
PAGE_SIZE = 100           # records per request
MAX_RECORDS_PER_SLICE = 20000   # openFDA refuses skip above 25000; lower SLICE_DAYS if you hit this
HTTP_RETRIES = 4          # retries for 429 and 5xx answers and for dropped connections
HTTP_BACKOFF_SECONDS = 2.0      # first pause, doubled after each failed attempt
HTTP_TIMEOUT_SECONDS = 30

# ClinicalTrials.gov: only studies that are still running.
CTGOV_STATUSES = "RECRUITING,ACTIVE_NOT_RECRUITING,ENROLLING_BY_INVITATION"
CTGOV_PAGE_SIZE = 100
CTGOV_MAX_PAGES = 100     # 10000 studies per ingredient; beyond that the load raises an error

# CMS hospitals
CMS_DATASET_ID = "xubh-q36u"      # Hospital General Information
CMS_PAGE_SIZE = 500
HOSPITAL_TYPES = ("Acute Care Hospitals", "Critical Access Hospitals")   # these get stock

# Synthetic inventory. No public source lists hospital stock, so it is generated.
# Every row carries is_synthetic = true.
INVENTORY_HOSPITAL_COUNT = 150
UNITS_MIN, UNITS_SPAN = 50, 950             # units on hand: 50 to 999
DAILY_USAGE_MIN, DAILY_USAGE_SPAN = 5, 40   # daily usage: 5 to 44

# Business rules
LOW_SUPPLY_DAYS = 14                    # fewer days of supply counts as low stock
VELOCITY_WINDOW_DAYS = 30               # alerts per drug are counted over this window
# Class I starts at 90 and no other class can reach 80, so with the default scores this
# threshold only matters for Class I.
SEVERITY_QUARANTINE_THRESHOLD = 80.0
VELOCITY_ESCALATE_THRESHOLD = 2         # alerts for one drug that escalate a Class II recall
# risk = severity * 0.6 + min(class 1 alerts * 15, 30) + min(low-stock sites * 0.5, 10)
# The maximum is 100.
RISK_WEIGHTS = {"severity": 0.6, "class1_per_alert": 15.0, "class1_cap": 30.0,
                "site_per_hospital": 0.5, "site_cap": 10.0}
