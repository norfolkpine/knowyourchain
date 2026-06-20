from kyc.common import addresses


def test_classify_btc_p2pkh():
    assert addresses.classify_btc("1BvBMSEYstWetqTFn5Au4m4GFg7xJaNVN2") == "p2pkh"


def test_classify_btc_p2sh():
    assert addresses.classify_btc("3J98t1WpEZ73CNmQviecrnyiWrnqRhWNLy") == "p2sh"


def test_classify_btc_bech32():
    assert addresses.classify_btc("bc1qar0srrr7xfkvy5l643lydnw9re59gtzzwf5mdq") == "bech32"


def test_classify_btc_rejects_garbage():
    assert addresses.classify_btc("not-an-address") is None
    assert addresses.classify_btc("") is None


def test_classify_eth_valid_and_case_insensitive():
    assert addresses.classify_eth("0x" + "a" * 40) == "eth"
    assert addresses.classify_eth("0x" + "A" * 40) == "eth"


def test_classify_eth_rejects_bad_length_and_prefix():
    assert addresses.classify_eth("0x" + "a" * 39) is None
    assert addresses.classify_eth("a" * 40) is None


def test_is_valid_dispatch():
    assert addresses.is_valid("btc", "bc1qar0srrr7xfkvy5l643lydnw9re59gtzzwf5mdq")
    assert not addresses.is_valid("eth", "nope")
