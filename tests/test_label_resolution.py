from kyc.logic.label_resolution import resolve, LABEL_RESOLUTION_VERSION


def _f(category, source, confidence=0.5, entity=None):
    return {"category": category, "entity_name": entity,
            "source": source, "confidence": confidence}


def test_no_facts_returns_none():
    assert resolve([]) is None


def test_ofac_beats_etherscan():
    out = resolve([_f("exchange", "etherscan", 0.9), _f("sanctioned", "ofac", 0.4)])
    assert out["category"] == "sanctioned"
    assert out["source"] == "ofac"
    assert out["label_resolution_version"] == LABEL_RESOLUTION_VERSION


def test_manual_override_wins():
    out = resolve([_f("scam", "manual", 0.1), _f("sanctioned", "ofac", 0.99)])
    assert out["source"] == "manual"


def test_same_source_higher_confidence_wins():
    out = resolve([_f("exchange", "github", 0.2), _f("mixer", "github", 0.8)])
    assert out["category"] == "mixer"


def test_category_tie_break_lexicographic():
    out = resolve([_f("mixer", "github", 0.5), _f("exchange", "github", 0.5)])
    assert out["category"] == "exchange"


def test_category_tie_break_prefix():
    out = resolve([_f("exchange_dex", "github", 0.5), _f("exchange", "github", 0.5)])
    assert out["category"] == "exchange"
