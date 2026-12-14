"""Synthetic stock numbers derived from a hash.

The same hospital and drug give the same numbers on every run and every machine. This Python
version can be tested against the Spark expression in synthetic_inventory.py.
"""
import hashlib
from typing import Tuple


def h32(*parts: str) -> int:
    """First 32 bits of SHA-256.

    Spark computes the same value with conv(substring(sha2(x, 256), 1, 8), 16, 10).
    """
    return int(hashlib.sha256("|".join(parts).encode()).hexdigest()[:8], 16)


def synthetic_stock(facility_id: str, drug_id: str, units_min: int, units_span: int,
                    usage_min: int, usage_span: int) -> Tuple[int, int, int]:
    # a different salt per quantity gives independent numbers for the same hospital and drug
    units = units_min + h32(facility_id, drug_id, "units") % units_span
    usage = usage_min + h32(facility_id, drug_id, "usage") % usage_span
    return units, usage, units // usage   # days of supply = units on hand / daily usage
