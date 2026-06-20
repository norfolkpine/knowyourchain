"""Heuristic proportional (haircut) allocation of BTC tx value into address edges.

Each output's value is split across all inputs in proportion to each input's
share of total input value. Therefore total allocated value equals total OUTPUT
value: transaction fees (total_in - total_out) are intentionally NOT attributed
to recipient addresses. Allocated edge value = out_val * (in_val / total_in).
"""


def allocate_haircut(tx_hash, inputs, outputs):
    total_out = sum(v for _, v in outputs)
    if total_out <= 0:
        return []
    sources = inputs if inputs else [(None, total_out)]
    total_in = sum(v for _, v in sources)
    edges = []
    for from_addr, in_val in sources:
        share = (in_val / total_in) if total_in else 0
        for to_addr, out_val in outputs:
            if out_val <= 0:
                continue
            edges.append({
                "tx_hash": tx_hash,
                "from_address": from_addr,
                "to_address": to_addr,
                "value": float(out_val * share) if inputs else float(out_val),
                "alloc_method": "haircut",
            })
    return edges
