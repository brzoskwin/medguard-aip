"""ClinicalTrials.gov v2 client: all running studies for one intervention (drug) name."""
from typing import Callable, List

from myproject.logic import http

API_PATH = "/api/v2"


def studies_url(base_url: str) -> str:
    """The source stores only the host, so the API path is added here.

    A base URL that already ends with the path is accepted as well.
    """
    base = base_url.rstrip("/")
    if not base.endswith(API_PATH):
        base += API_PATH
    return base + "/studies"


def fetch_studies(get: Callable, base_url: str, ingredient: str, statuses: str, page_size: int,
                  max_pages: int, retries: int, backoff: float, timeout: int,
                  sleep=None) -> List[dict]:
    """Follows nextPageToken until the API stops sending one.

    More than max_pages pages raises an error, so a partial list is never returned.
    """
    kwargs = {"sleep": sleep} if sleep else {}   # only tests replace the real sleep
    url = studies_url(base_url)
    out: List[dict] = []
    token = None
    for _ in range(max_pages):
        # query.intr searches the intervention field, filter.overallStatus keeps running trials
        params = {"query.intr": ingredient, "filter.overallStatus": statuses,
                  "pageSize": page_size, "format": "json"}
        if token:
            params["pageToken"] = token   # this API continues with a token
        resp = http.get_with_retry(get, url, params, timeout, retries, backoff, **kwargs)
        payload = resp.json()
        out.extend(payload.get("studies", []))
        token = payload.get("nextPageToken")
        if not token:
            return out   # no token: that was the last page
    raise http.ApiError(f"ClinicalTrials.gov paging for {ingredient} exceeded {max_pages} pages")
