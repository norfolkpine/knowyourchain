"""Pure address classification/validation. Syntactic only (no checksum verify in v1)."""
import re

_BTC_BASE58 = re.compile(r"^[123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz]{25,34}$")
_BTC_BECH32 = re.compile(r"^(bc1)[0-9ac-hj-np-z]{6,87}$")
_ETH = re.compile(r"^0x[0-9a-fA-F]{40}$")


def classify_btc(address: str) -> str | None:
    if not address:
        return None
    if _BTC_BECH32.match(address):
        return "bech32"
    if _BTC_BASE58.match(address):
        if address.startswith("1"):
            return "p2pkh"
        if address.startswith("3"):
            return "p2sh"
    return None


def classify_eth(address: str) -> str | None:
    if address and _ETH.match(address):
        return "eth"
    return None


def is_valid(chain: str, address: str) -> bool:
    if chain == "btc":
        return classify_btc(address) is not None
    if chain == "eth":
        return classify_eth(address) is not None
    return False
