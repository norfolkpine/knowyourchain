"""Resolve multi-source label facts into a single winning label."""

LABEL_RESOLUTION_VERSION = "1.0.0"
SOURCE_PRIORITY = {
    "manual": 100, "ofac": 90, "exchange_set": 60,
    "etherscan": 50, "github": 30, "chainabuse": 20,
}


def resolve(facts):
    if not facts:
        return None
    best = max(
        facts,
        key=lambda f: (SOURCE_PRIORITY.get(f["source"], 0),
                       f.get("confidence") or 0.0,
                       # category asc tie-break: smaller string should win,
                       # so invert by comparing on a tuple where we negate rank
                       tuple(-ord(c) for c in (f["category"] or ""))),
    )
    return {**best, "label_resolution_version": LABEL_RESOLUTION_VERSION}
