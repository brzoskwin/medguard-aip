"""Decision policy: which action and priority an alert gets.

The AIP Logic prompt in the manual is written from the same rules. They live in code so
they can be tested.
"""
from typing import Sequence


def triage(alert: dict, drug: dict, site_days_of_supply: Sequence[int], has_active_phase3: bool,
           severity_threshold: float, velocity_threshold: int, low_supply_days: int) -> dict:
    sites = len(site_days_of_supply)
    # with no exposed site there is nothing to measure; a huge value keeps min() defined
    min_days = min(site_days_of_supply) if site_days_of_supply else 10**6
    # P1: Class I, or a very severe alert that reaches at least one site
    # (with the default scores the second condition only matches Class I as well)
    if alert["classification"] == "Class I" or (
            alert["severity_score"] >= severity_threshold and sites > 0):
        action, prio = "QUARANTINE_IMMEDIATE", "P1"
    # P2: a Class II recall that repeats, or a drug in an active phase 3 trial
    elif alert["classification"] == "Class II" and (
            alert["rolling_30d_alerts"] >= velocity_threshold or has_active_phase3):
        action, prio = "ESCALATE_MEDICAL_BOARD", "P2"
    # P3: watch only
    else:
        action, prio = "MONITOR_ONLY", "P3"
    # stock warning when a quarantine would leave a critical-care drug short somewhere
    stockout = (action == "QUARANTINE_IMMEDIATE" and bool(drug.get("is_critical_care"))
                and min_days < low_supply_days)
    return {"recommended_action": action, "priority": prio, "stockout_warning": stockout,
            "exposed_sites": sites}
