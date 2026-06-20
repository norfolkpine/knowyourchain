"""Static configuration: source paths, region, Unity Catalog names."""
import os

S3_ROOT = "s3://aws-public-blockchain/v1.0"
S3_REGION = "us-east-2"
CHAINS = ("btc", "eth")
DATASETS = ("blocks", "transactions")
CATALOG = {"bronze": "kyc_bronze", "silver": "kyc_silver", "gold": "kyc_gold"}


def source_path(chain: str, dataset: str) -> str:
    """Return S3 path for a given chain and dataset.

    Args:
        chain: One of ("btc", "eth")
        dataset: One of ("blocks", "transactions")

    Returns:
        S3 path with trailing slash

    Raises:
        ValueError: If chain or dataset is not supported
    """
    if chain not in CHAINS:
        raise ValueError(f"unsupported chain: {chain!r}")
    if dataset not in DATASETS:
        raise ValueError(f"unsupported dataset: {dataset!r}")
    return f"{S3_ROOT}/{chain}/{dataset}/"


def catalog(layer: str) -> str:
    """Return Unity Catalog name with optional environment prefix.

    Reads KYC_CATALOG_PREFIX from environment (default empty string).
    E.g. with no env var: catalog("bronze") == "kyc_bronze"
    With KYC_CATALOG_PREFIX="dev_": catalog("bronze") == "dev_kyc_bronze"

    Args:
        layer: One of ("bronze", "silver", "gold")

    Returns:
        Prefixed catalog name

    Raises:
        ValueError: If layer is not in CATALOG
    """
    if layer not in CATALOG:
        raise ValueError(f"unknown layer: {layer!r}")
    prefix = os.environ.get("KYC_CATALOG_PREFIX", "")
    return f"{prefix}{CATALOG[layer]}"
