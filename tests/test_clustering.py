from kyc.logic.clustering import cospend_pairs, connected_components


def test_cospend_pairs_star_from_first():
    assert set(cospend_pairs(["A", "B", "C"])) == {("A", "B"), ("A", "C")}


def test_cospend_pairs_single_input_no_edges():
    assert cospend_pairs(["A"]) == []


def test_cospend_pairs_dedup_and_no_self():
    assert set(cospend_pairs(["A", "A", "B"])) == {("A", "B")}


def test_connected_components_merges_transitively():
    pairs = [("A", "B"), ("B", "C"), ("X", "Y")]
    cc = connected_components(pairs)
    assert cc["A"] == cc["B"] == cc["C"] == "A"   # smallest member is the id
    assert cc["X"] == cc["Y"] == "X"
