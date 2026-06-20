import pytest
from kyc.common import config


def test_source_path_btc_transactions():
    assert config.source_path("btc", "transactions") == \
        "s3://aws-public-blockchain/v1.0/btc/transactions/"


def test_source_path_rejects_unknown_chain():
    with pytest.raises(ValueError):
        config.source_path("doge", "blocks")


def test_catalog_names():
    assert config.CATALOG["bronze"] == "kyc_bronze"
    assert config.CHAINS == ("btc", "eth")


def test_catalog_default_bronze():
    """Test catalog() returns correct name with no prefix."""
    assert config.catalog("bronze") == "kyc_bronze"


def test_catalog_with_dev_prefix(monkeypatch):
    """Test catalog() returns prefixed name when env var is set."""
    monkeypatch.setenv("KYC_CATALOG_PREFIX", "dev_")
    assert config.catalog("silver") == "dev_kyc_silver"


def test_catalog_unknown_layer():
    """Test catalog() raises ValueError for unknown layer."""
    with pytest.raises(ValueError):
        config.catalog("unknown")
