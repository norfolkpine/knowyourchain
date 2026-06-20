"""Common-input-ownership edge generation + small union-find for clustering."""


def cospend_pairs(input_addresses):
    uniq = list(dict.fromkeys(a for a in input_addresses if a))
    if len(uniq) < 2:
        return []
    head = uniq[0]
    return [(head, other) for other in uniq[1:]]


def connected_components(pairs):
    parent = {}

    def find(x):
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a, b):
        ra, rb = find(a), find(b)
        if ra == rb:
            return
        lo, hi = sorted([ra, rb])
        parent[hi] = lo

    for a, b in pairs:
        union(a, b)
    return {node: find(node) for node in parent}
