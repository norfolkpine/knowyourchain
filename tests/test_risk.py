from kyc.logic.risk import score, SCORE_VERSION


def test_sanctioned_is_max():
    out = score("sanctioned", None, {})
    assert out["risk_score"] == 100.0
    assert any("sanctioned" in r for r in out["risk_reasons"])
    assert out["score_version"] == SCORE_VERSION


def test_proximity_one_hop_adds_forty():
    out = score("exchange", 1, {"counterparty_count": 5})
    assert out["risk_score"] == 60.0  # 20 base + 40
    assert any("1 hop" in r for r in out["risk_reasons"])


def test_clamped_to_hundred():
    out = score("mixer", 1, {"counterparty_count": 2000})  # 90+40+5 -> 100
    assert out["risk_score"] == 100.0


def test_unknown_category_zero_base():
    out = score(None, None, {})
    assert out["risk_score"] == 0.0
    assert out["risk_inputs"]["category"] is None


def test_risk_inputs_capture():
    out = score("scam", 2, {"counterparty_count": 3})
    assert out["risk_inputs"] == {"category": "scam", "hops_to_illicit": 2,
                                  "counterparty_count": 3}
