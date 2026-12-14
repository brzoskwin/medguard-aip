"""Links a recall or a trial to a watchlist drug. Pure Python, tested without Spark.

A doubtful match stays UNMAPPED, with the reason in match_method. A recall linked to the
wrong drug could trigger the wrong quarantine.
"""
import re
from typing import Iterable, List, Sequence, Tuple

UNMAPPED = "UNMAPPED"


def _norm(items: Iterable[str]) -> str:
    # lower case and join, so one regex search covers the whole list
    return " ".join(s.lower() for s in (items or []) if s)


def _hits(text: str, watchlist: Sequence[dict]) -> List[str]:
    found = []
    for w in watchlist:
        # \b limits the match to whole words, so "morphine" does not match "hydromorphone"
        if re.search(r"\b" + re.escape(w["ingredient"].lower()) + r"\b", text):
            if w["drug_id"] not in found:
                found.append(w["drug_id"])
    return found


def match_drug(generic_names, substance_names, description: str,
               watchlist: Sequence[dict]) -> Tuple[str, str]:
    """openFDA's harmonised names first, free text second.

    One hit is a match. Several hits are ambiguous and stay unmapped.
    """
    # 1. harmonised openFDA names, the most reliable signal
    structured = _hits(_norm(generic_names) + " " + _norm(substance_names), watchlist)
    if len(structured) == 1:
        return structured[0], "openfda_field"
    if len(structured) > 1:
        return UNMAPPED, "ambiguous_openfda_field"
    # 2. the description text, only when step 1 found nothing
    text = _hits((description or "").lower(), watchlist)
    if len(text) == 1:
        return text[0], "description_text"
    if len(text) > 1:
        return UNMAPPED, "ambiguous_description"
    return UNMAPPED, "no_match"
