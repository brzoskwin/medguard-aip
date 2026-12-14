"""Date arithmetic for incremental loads. Pure Python, so it is tested without Spark."""
from datetime import date, datetime, timedelta
from typing import Iterator, Optional, Tuple

# openFDA writes dates as YYYYMMDD, without separators.
FMT = "%Y%m%d"


def fmt(d: date) -> str:
    return d.strftime(FMT)


def parse(s: str) -> date:
    return datetime.strptime(s, FMT).date()


def compute_window(prev_max: Optional[str], today: date, backfill_days: int,
                   lookback_days: int) -> Tuple[date, date]:
    """First run: today minus backfill. Later runs: previous watermark minus lookback.

    prev_max is the newest report_date already stored, or None on the first run.
    The start is never later than today.
    """
    if backfill_days < 1 or lookback_days < 0:
        raise ValueError("backfill_days must be >= 1 and lookback_days >= 0")
    if prev_max:
        start = parse(prev_max) - timedelta(days=lookback_days)
    else:
        start = today - timedelta(days=backfill_days)
    # a watermark in the future must not produce a window that ends before it starts
    return min(start, today), today


def slices(start: date, end: date, days: int) -> Iterator[Tuple[date, date]]:
    """Non-overlapping inclusive date slices covering [start, end].

    One query over a year would exceed the API paging limit, so the window is cut up.
    """
    if days < 1:
        raise ValueError("days must be >= 1")
    if start > end:
        raise ValueError("start after end")
    cur = start
    while cur <= end:
        nxt = min(cur + timedelta(days=days - 1), end)   # the last slice stops at end
        yield cur, nxt
        cur = nxt + timedelta(days=1)
