from kyc.logic.btc_allocation import allocate_haircut


def test_single_in_single_out():
    edges = allocate_haircut("tx1", [("A", 100)], [("B", 100)])
    assert edges == [{"tx_hash": "tx1", "from_address": "A",
                      "to_address": "B", "value": 100.0, "alloc_method": "haircut"}]


def test_two_in_two_out_proportional():
    edges = allocate_haircut("tx2", [("A", 60), ("B", 40)], [("C", 50), ("D", 50)])
    # 4 edges; each input split 50/50 across outputs.
    by_pair = {(e["from_address"], e["to_address"]): e["value"] for e in edges}
    assert by_pair[("A", "C")] == 30.0
    assert by_pair[("A", "D")] == 30.0
    assert by_pair[("B", "C")] == 20.0
    assert by_pair[("B", "D")] == 20.0


def test_coinbase_has_null_source():
    edges = allocate_haircut("cb", [], [("M", 625)])
    assert edges == [{"tx_hash": "cb", "from_address": None,
                      "to_address": "M", "value": 625.0, "alloc_method": "haircut"}]


def test_zero_output_value_yields_no_edges():
    assert allocate_haircut("z", [("A", 10)], [("B", 0)]) == []


def test_fee_bearing_tx_allocates_only_output_value():
    # total_in=100, total_out=90 (10 fee). Allocated total must equal total OUTPUT (90),
    # not total input — fees are not attributed to recipients.
    edges = allocate_haircut("txfee", [("A", 100)], [("B", 90)])
    assert sum(e["value"] for e in edges) == 90.0
    assert edges[0]["from_address"] == "A"
    assert edges[0]["to_address"] == "B"
