"""openFDA client for drug enforcement (recall) reports, fetched one date slice at a time."""
from datetime import date
from typing import Callable, List

from myproject.logic import http, windows

ENDPOINT = "/drug/enforcement.json"


def build_search(start: date, end: date) -> str:
    # range syntax: field:[from TO to], both ends inclusive
    return f"report_date:[{windows.fmt(start)} TO {windows.fmt(end)}]"


def _is_no_match(resp) -> bool:
    """True for openFDA's answer to a search without matches: HTTP 404 with code NOT_FOUND.

    A 404 without that body means a wrong host or path, and must not pass as an empty result.
    """
    try:
        error = resp.json().get("error") or {}
    except ValueError:
        return False
    return error.get("code") == "NOT_FOUND"


def fetch_slice(get: Callable, base_url: str, start: date, end: date, page_size: int,
                max_records: int, retries: int, backoff: float, timeout: int,
                sleep=None) -> List[dict]:
    """All records of one date slice, checked against the total the API reports."""
    kwargs = {"sleep": sleep} if sleep else {}   # only tests replace the real sleep
    out: List[dict] = []
    total = None
    skip = 0
    while True:
        params = {"search": build_search(start, end), "limit": page_size, "skip": skip}
        resp = http.get_with_retry(
            get, base_url.rstrip("/") + ENDPOINT, params, timeout, retries, backoff,
            ok_statuses=(200, 404), **kwargs)
        if resp.status_code == 404:
            if not _is_no_match(resp):
                raise http.ApiError(f"HTTP 404 for {start}..{end} without a NOT_FOUND body")
            break   # nothing matched in this slice
        payload = resp.json()
        results = payload.get("results", [])
        total = payload.get("meta", {}).get("results", {}).get("total", total)
        out.extend(results)
        if len(results) < page_size:
            break   # a short page is the last one
        skip += page_size
        if skip >= max_records:
            # the slice is too big for one query; returning it cut off would hide missing data
            raise http.ApiError(
                f"Slice {start}..{end} reached {max_records} records; reduce SLICE_DAYS")
    if total is not None and len(out) != total:
        raise http.ApiError(f"Slice {start}..{end}: received {len(out)} of {total} records")
    return out


def fetch_window(get: Callable, base_url: str, start: date, end: date, slice_days: int,
                 **kw) -> List[dict]:
    """All records of the window, fetched slice by slice."""
    records: List[dict] = []
    for a, b in windows.slices(start, end, slice_days):
        records.extend(fetch_slice(get, base_url, a, b, **kw))
    return records
