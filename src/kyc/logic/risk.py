"""Rule-based, explainable risk scoring (v1)."""

SCORE_VERSION = "1.0.0"
CATEGORY_SEVERITY = {
    "sanctioned": 100, "mixer": 90, "scam": 80,
    "gambling": 50, "exchange": 20, "defi": 10,
}
_PROXIMITY_BONUS = {1: 40, 2: 20, 3: 10}


def score(category, hops_to_illicit, features):
    reasons = []
    base = CATEGORY_SEVERITY.get(category or "", 0)
    if base:
        reasons.append(f"category '{category}' severity {base}")
    total = base

    bonus = _PROXIMITY_BONUS.get(hops_to_illicit, 0)
    if bonus:
        total += bonus
        reasons.append(f"{hops_to_illicit} hop(s) from known-illicit (+{bonus})")

    cc = features.get("counterparty_count", 0) or 0
    if cc > 1000:
        total += 5
        reasons.append(f"high counterparty count {cc} (+5)")

    total = min(float(total), 100.0)
    return {
        "risk_score": total,
        "risk_reasons": reasons,
        "risk_inputs": {"category": category, "hops_to_illicit": hops_to_illicit,
                        "counterparty_count": cc},
        "score_version": SCORE_VERSION,
    }
