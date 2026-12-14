"""CMS Provider Data Catalog client: pages through one dataset with limit and offset."""
from typing import Callable, List

from myproject.logic import http


def fetch_all(get: Callable, base_url: str, dataset_id: str, page_size: int, retries: int,
              backoff: float, timeout: int, sleep=None) -> List[dict]:
    """Every row of the dataset.

    The API reports a total, which is checked against the rows received.
    """
    kwargs = {"sleep": sleep} if sleep else {}   # only tests replace the real sleep
    url = f"{base_url.rstrip('/')}/provider-data/api/1/datastore/query/{dataset_id}/0"
    out: List[dict] = []
    total = None
    offset = 0
    while True:
        resp = http.get_with_retry(get, url, {"limit": page_size, "offset": offset}, timeout,
                                   retries, backoff, **kwargs)
        payload = resp.json()
        if "results" not in payload:
            # a wrong dataset id returns a different shape
            raise http.ApiError("CMS response has no 'results' key; check the dataset id")
        rows = payload["results"]
        total = payload.get("count", total)
        out.extend(rows)
        offset += len(rows)   # advance by what arrived, the server may cap the page size
        if not rows:
            break
        if total is not None:
            if offset >= total:
                break
        elif len(rows) < page_size:
            break   # no total reported: a short page is the last one
    if total is not None and len(out) != total:
        raise http.ApiError(f"CMS dataset {dataset_id}: received {len(out)} of {total} rows")
    return out
