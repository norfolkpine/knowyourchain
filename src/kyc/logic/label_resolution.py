"""Resolve multi-source label facts into a single winning label."""

LABEL_RESOLUTION_VERSION = "1.0.0"
SOURCE_PRIORITY = {
    "manual": 100, "ofac": 90, "exchange_set": 60,
    "etherscan": 50, "github": 30, "chainabuse": 20,
}


def resolve(facts):
    if not facts:
        return None
    best = min(
        facts,
        key=lambda f: (-SOURCE_PRIORITY.get(f["source"], 0),
                       -(f.get("confidence") or 0.0),
                       f["category"] or ""),
    )
    return {**best, "label_resolution_version": LABEL_RESOLUTION_VERSION}
