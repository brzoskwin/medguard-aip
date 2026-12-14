import os
import re
from datetime import date
import pytest
from myproject import config as C
from myproject.logic import windows, http, openfda, ctgov, cms, severity, matching, stock, triage


class R:
    def __init__(self, status, payload=None, text=""):
        self.status_code, self._p, self.text = status, payload or {}, text
    def json(self): return self._p


def seq(*responses):
    it = iter(responses); calls = []
    def get(url, params=None, timeout=None):
        calls.append((url, dict(params)))
        return next(it)
    get.calls = calls
    return get


# ---------------- windows ----------------
def test_first_run_uses_backfill_relative_to_today():
    s, e = windows.compute_window(None, date(2026, 12, 13), 365, 30)
    assert (s, e) == (date(2025, 12, 13), date(2026, 12, 13))

def test_incremental_run_goes_back_by_lookback():
    s, e = windows.compute_window("20261201", date(2026, 12, 13), 365, 30)
    assert s == date(2026, 11, 1) and e == date(2026, 12, 13)

def test_window_never_in_future_and_rejects_bad_input():
    s, e = windows.compute_window("20270101", date(2026, 12, 13), 365, 0)
    assert s == e == date(2026, 12, 13)
    with pytest.raises(ValueError): windows.compute_window("2026-12-01", date(2026, 12, 13), 365, 30)
    with pytest.raises(ValueError): windows.compute_window(None, date(2026, 12, 13), 0, 30)

def test_slices_cover_range_without_gaps_or_overlap():
    out = list(windows.slices(date(2026, 1, 1), date(2026, 3, 10), 31))
    assert out[0][0] == date(2026, 1, 1) and out[-1][1] == date(2026, 3, 10)
    for (a, b), (c, d) in zip(out, out[1:]):
        assert (c - b).days == 1 and a <= b
    assert list(windows.slices(date(2026, 5, 5), date(2026, 5, 5), 31)) == [(date(2026, 5, 5), date(2026, 5, 5))]
    with pytest.raises(ValueError): list(windows.slices(date(2026, 5, 6), date(2026, 5, 5), 31))


# ---------------- http / openfda ----------------
def test_retry_then_success_and_backoff_growth():
    sleeps = []
    get = seq(R(429), R(503), R(200, {"results": []}))
    resp = http.get_with_retry(get, "u", {}, 5, 4, 2.0, sleep=sleeps.append)
    assert resp.status_code == 200 and sleeps == [2.0, 4.0]

def test_retries_exhausted_and_non_retryable_raise():
    with pytest.raises(http.ApiError): http.get_with_retry(seq(R(500), R(500), R(500)), "u", {}, 5, 2, 0, sleep=lambda s: None)
    with pytest.raises(http.ApiError): http.get_with_retry(seq(R(403)), "u", {}, 5, 4, 0, sleep=lambda s: None)

def test_network_errors_are_retried_and_then_reported():
    sleeps, state = [], {"n": 0}
    def flaky(url, params=None, timeout=None):
        state["n"] += 1
        if state["n"] < 3: raise ConnectionError("reset by peer")
        return R(200)
    assert http.get_with_retry(flaky, "u", {}, 5, 4, 1.0, sleep=sleeps.append).status_code == 200 and sleeps == [1.0, 2.0]
    def down(url, params=None, timeout=None): raise TimeoutError("timed out")
    with pytest.raises(http.ApiError, match="3 attempts"): http.get_with_retry(down, "u", {}, 5, 2, 0, sleep=lambda s: None)

def kw(**o):
    d = dict(page_size=2, max_records=10, retries=1, backoff=0, timeout=5, sleep=lambda s: None); d.update(o); return d

def test_openfda_pagination_until_short_page():
    get = seq(R(200, {"results": [{"a": 1}, {"a": 2}]}), R(200, {"results": [{"a": 3}]}))
    out = openfda.fetch_slice(get, "https://api.fda.gov/", date(2026, 1, 1), date(2026, 1, 31), **kw())
    assert len(out) == 3
    assert [c[1]["skip"] for c in get.calls] == [0, 2]
    assert get.calls[0][0] == "https://api.fda.gov/drug/enforcement.json"
    assert get.calls[0][1]["search"] == "report_date:[20260101 TO 20260131]"

def test_openfda_no_match_is_empty_but_other_failures_are_errors():
    nf = R(404, {"error": {"code": "NOT_FOUND", "message": "No matches found!"}})
    assert openfda.fetch_slice(seq(nf), "https://x", date(2026, 1, 1), date(2026, 1, 2), **kw()) == []
    with pytest.raises(http.ApiError):   # a 404 without the NOT_FOUND body is a wrong URL, not "no data"
        openfda.fetch_slice(seq(R(404)), "https://x", date(2026, 1, 1), date(2026, 1, 2), **kw())
    with pytest.raises(http.ApiError):
        openfda.fetch_slice(seq(R(500), R(500)), "https://x", date(2026, 1, 1), date(2026, 1, 2), **kw())

def test_openfda_checks_received_records_against_reported_total():
    page = lambda n, total: R(200, {"meta": {"results": {"total": total}}, "results": [{"a": i} for i in range(n)]})
    ok = openfda.fetch_slice(seq(page(2, 3), page(1, 3)), "https://x", date(2026, 1, 1), date(2026, 1, 2), **kw())
    assert len(ok) == 3
    with pytest.raises(http.ApiError, match="1 of 5"):   # the API promised 5 but the last page ended at 1
        openfda.fetch_slice(seq(page(1, 5)), "https://x", date(2026, 1, 1), date(2026, 1, 2), **kw())

def test_openfda_cap_is_an_error_not_a_silent_cut():
    full = R(200, {"results": [{"a": 1}, {"a": 2}]})
    with pytest.raises(http.ApiError, match="reduce SLICE_DAYS"):
        openfda.fetch_slice(seq(*[full] * 20), "https://x", date(2026, 1, 1), date(2026, 1, 2), **kw(max_records=6))

def test_openfda_window_queries_every_slice():
    get = seq(*[R(404, {"error": {"code": "NOT_FOUND"}})] * 3)
    openfda.fetch_window(get, "https://x", date(2026, 1, 1), date(2026, 3, 5), 31, **kw())
    assert len(get.calls) == 3

# ---------------- ctgov / cms ----------------
def test_ctgov_follows_tokens_and_guards_page_limit():
    get = seq(R(200, {"studies": [1], "nextPageToken": "t1"}), R(200, {"studies": [2]}))
    out = ctgov.fetch_studies(get, "https://c/api/v2", "metformin", "RECRUITING", 1, 5, 1, 0, 5, sleep=lambda s: None)
    assert out == [1, 2] and get.calls[1][1]["pageToken"] == "t1"
    endless = [R(200, {"studies": [1], "nextPageToken": "t"})] * 10
    with pytest.raises(http.ApiError, match="exceeded"):
        ctgov.fetch_studies(seq(*endless), "https://c", "x", "S", 1, 3, 1, 0, 5, sleep=lambda s: None)

def test_ctgov_adds_the_api_path_once():
    assert ctgov.studies_url("https://clinicaltrials.gov") == "https://clinicaltrials.gov/api/v2/studies"
    assert ctgov.studies_url("https://clinicaltrials.gov/") == "https://clinicaltrials.gov/api/v2/studies"
    assert ctgov.studies_url("https://clinicaltrials.gov/api/v2") == "https://clinicaltrials.gov/api/v2/studies"
    get = seq(R(200, {"studies": [1]}))
    ctgov.fetch_studies(get, "https://clinicaltrials.gov", "x", "S", 5, 3, 1, 0, 5, sleep=lambda s: None)
    assert get.calls[0][0] == "https://clinicaltrials.gov/api/v2/studies"

def test_cms_uses_reported_count_and_survives_a_smaller_page_than_requested():
    get = seq(R(200, {"results": [1, 2], "count": 5}), R(200, {"results": [3, 4], "count": 5}), R(200, {"results": [5], "count": 5}))
    assert cms.fetch_all(get, "https://d", "x", 10, 1, 0, 5, sleep=lambda s: None) == [1, 2, 3, 4, 5]
    assert [c[1]["offset"] for c in get.calls] == [0, 2, 4]
    short = seq(R(200, {"results": [1, 2], "count": 5}), R(200, {"results": [], "count": 5}))
    with pytest.raises(http.ApiError, match="2 of 5"): cms.fetch_all(short, "https://d", "x", 10, 1, 0, 5, sleep=lambda s: None)

def test_cms_offset_paging_and_bad_payload():
    get = seq(R(200, {"results": [1, 2]}), R(200, {"results": [3]}))
    assert cms.fetch_all(get, "https://data.cms.gov", "xubh-q36u", 2, 1, 0, 5, sleep=lambda s: None) == [1, 2, 3]
    assert get.calls[1][1]["offset"] == 2 and "xubh-q36u" in get.calls[0][0]
    with pytest.raises(http.ApiError): cms.fetch_all(seq(R(200, {"oops": 1})), "https://d", "x", 2, 1, 0, 5, sleep=lambda s: None)


# ---------------- severity & lot ----------------
@pytest.mark.parametrize("cls,reason,expected", [
    ("Class I", "Lack of sterility assurance", 100.0),
    ("Class II", "Nitrosamine impurity", 65.0),
    ("Class III", "Carton labeling typo", 20.0),
    ("Class III", None, 25.0),
    (None, "potency", 30.0),
    ("Class I", "particulate and potency", 100.0),
])
def test_severity_scores(cls, reason, expected):
    assert severity.severity_score(cls, reason) == expected

@pytest.mark.parametrize("text,expected", [
    ("Lot #EPI-992A Exp 08/2027", "EPI-992A"), ("Batch: MET-4410-X", "MET-4410-X"),
    ("Lot MET-4499-Z", "MET-4499-Z"), ("No lot printed", ""), (None, ""), ("lot: 12345; lot: 99", "12345"),
    ("Bar-lot unrelated", ""),
])
def test_lot_regex(text, expected):
    assert severity.extract_lot(text) == expected


# ---------------- matching ----------------
WL = [{"drug_id": "DRUG-EPI", "ingredient": "epinephrine"}, {"drug_id": "DRUG-LID", "ingredient": "lidocaine"},
      {"drug_id": "DRUG-MET", "ingredient": "metformin"}]

def test_matching_precedence_and_ambiguity():
    assert matching.match_drug(["EPINEPHRINE"], [], "x", WL) == ("DRUG-EPI", "openfda_field")
    assert matching.match_drug([], [], "Metformin Hydrochloride ER 500mg", WL) == ("DRUG-MET", "description_text")
    assert matching.match_drug([], [], "Lidocaine with Epinephrine injection", WL) == ("UNMAPPED", "ambiguous_description")
    assert matching.match_drug(["lidocaine", "epinephrine"], None, "", WL) == ("UNMAPPED", "ambiguous_openfda_field")
    assert matching.match_drug(None, None, "Ibuprofen 200mg", WL) == ("UNMAPPED", "no_match")
    assert matching.match_drug([], [], None, WL) == ("UNMAPPED", "no_match")

def test_matching_respects_word_boundaries():
    assert matching.match_drug([], [], "premetformin blend", WL)[0] == "UNMAPPED"


# ---------------- synthetic stock ----------------
def test_stock_is_deterministic_and_in_range():
    seen = set()
    for i in range(500):
        u, d, days = stock.synthetic_stock(f"F{i:05d}", "DRUG-EPI", C.UNITS_MIN, C.UNITS_SPAN, C.DAILY_USAGE_MIN, C.DAILY_USAGE_SPAN)
        assert C.UNITS_MIN <= u < C.UNITS_MIN + C.UNITS_SPAN and C.DAILY_USAGE_MIN <= d < C.DAILY_USAGE_MIN + C.DAILY_USAGE_SPAN
        assert days == u // d and days >= 0
        seen.add(u)
    assert len(seen) > 300
    a = stock.synthetic_stock("F1", "D", 50, 950, 5, 40)
    assert a == stock.synthetic_stock("F1", "D", 50, 950, 5, 40)

def test_spark_hash_formula_matches_python_hash():
    import hashlib
    s = "F00042|DRUG-EPI|units"
    assert stock.h32("F00042", "DRUG-EPI", "units") == int(hashlib.sha256(s.encode()).hexdigest()[:8], 16)
    src = open(os.path.join(os.path.dirname(__file__), "..", "transforms-python", "src", "myproject", "datasets", "transformed", "synthetic_inventory.py")).read()
    assert 'F.concat_ws("|", *cols)' in src and "F.sha2(" in src and "1, 8), 16, 10" in src


# ---------------- triage policy ----------------
A = lambda c, s=50.0, v=1: {"classification": c, "severity_score": s, "rolling_30d_alerts": v}
def T(alert, days, phase3=False, critical=True):
    return triage.triage(alert, {"is_critical_care": critical}, days, phase3, C.SEVERITY_QUARANTINE_THRESHOLD, C.VELOCITY_ESCALATE_THRESHOLD, C.LOW_SUPPLY_DAYS)

def test_triage_paths():
    r = T(A("Class I", 100), [9, 40]); assert (r["recommended_action"], r["priority"], r["stockout_warning"]) == ("QUARANTINE_IMMEDIATE", "P1", True)
    assert T(A("Class I", 100), [30])["stockout_warning"] is False
    assert T(A("Class I", 100), [9], critical=False)["stockout_warning"] is False
    assert T(A("Class II", 85), [20])["priority"] == "P1"
    assert T(A("Class II", 85), [])["priority"] == "P3"   # severe, but no exposed site and no repeat
    assert T(A("Class II", 55, 2), [])["priority"] == "P2"
    assert T(A("Class II", 55, 1), [], phase3=True)["priority"] == "P2"
    assert T(A("Class II", 55, 1), [])["priority"] == "P3"
    assert T(A("Class III", 25), [3])["recommended_action"] == "MONITOR_ONLY"
