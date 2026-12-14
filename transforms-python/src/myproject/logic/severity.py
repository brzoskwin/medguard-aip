"""Severity score and lot number extraction. Pure Python, tested without Spark.

The FDA class gives the starting score. The free-text reason moves it up or down.
"""
import re
from typing import Optional

# FDA classes: I = serious harm or death reasonably likely, II = temporary or reversible
# harm, III = harm unlikely.
BASE = {"Class I": 90.0, "Class II": 55.0, "Class III": 25.0}
DEFAULT_BASE = 20.0   # unknown or missing class: listed, but low
# reasons that point to contamination, impurities or a drug that may not work
UP_KEYWORDS = ("sterility", "nitrosamine", "particulate", "life-threatening", "potency")
DOWN_KEYWORDS = ("labeling",)   # labelling errors are usually less dangerous
# The same pattern goes to Spark regexp_extract, so the tests cover the production regex.
# The lookahead requires a digit, so a word after "lot" is not mistaken for a lot number.
LOT_REGEX = r"(?i)\b(?:lot|batch)[\s#:.-]+((?=[A-Z0-9-]*\d)[A-Z0-9-]+)"


def severity_score(classification: Optional[str], reason: Optional[str]) -> float:
    score = BASE.get((classification or "").strip(), DEFAULT_BASE)
    text = (reason or "").lower()
    if any(k in text for k in UP_KEYWORDS):
        score += 10.0
    if any(k in text for k in DOWN_KEYWORDS):
        score -= 5.0
    return min(100.0, max(0.0, score))   # a data check enforces 0 to 100


def extract_lot(code_info: Optional[str]) -> str:
    m = re.search(LOT_REGEX, code_info or "")
    return m.group(1) if m else ""   # empty string when no lot number is found
