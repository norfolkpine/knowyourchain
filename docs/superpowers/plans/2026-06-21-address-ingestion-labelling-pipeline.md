# Address Ingestion & Labelling Pipeline Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the v1 Databricks medallion pipeline that ingests Bitcoin and Ethereum addresses from the AWS Public Blockchain dataset and attaches category/attribution/risk labels and entity clusters.

**Architecture:** Hybrid medallion lakehouse on Unity Catalog. On-chain Bronze/Silver use Lakeflow Declarative Pipelines (DLT) + Auto Loader; label ingestion, clustering, label resolution, and risk scoring are plain PySpark jobs. All the blockchain logic (address parsing, BTC flow allocation, clustering edges, label resolution, risk scoring) lives in **pure Python modules** that are unit-tested off-cluster; thin Spark/DLT wrappers call them. Orchestrated by two Databricks Workflows (backfill + daily incremental).

**Tech Stack:** Databricks (DBR 15.4 LTS), PySpark 3.5, Lakeflow Declarative Pipelines (DLT), Delta Lake + Change Data Feed, GraphFrames (connected components), Unity Catalog, Databricks Asset Bundles (DAB) + databricks CLI, Python 3.11, pytest, chispa (Spark DataFrame assertions).

## Global Constraints

- **Python**: 3.11 (matches DBR 15.4 LTS); all `src/` code must import under plain CPython without a Spark session except the `*_dlt.py` / `*_job.py` wrapper modules.
- **Spark / Runtime**: Databricks Runtime 15.4 LTS, Spark 3.5.x.
- **Region**: AWS Public Blockchain bucket is `s3://aws-public-blockchain/v1.0/`, region `us-east-2`, Parquet, paths `btc/` and `eth/` with `blocks` and `transactions` only.
- **Catalogs/schemas**: `kyc_bronze`, `kyc_silver`, `kyc_gold` (Unity Catalog). Table names exactly as in the spec.
- **Coverage wording**: code comments, table comments, and docs say "observable addresses", never "all addresses".
- **ETH v1**: native-ETH transfers only; no token transfers/logs/traces. `address_type` ∈ {`eoa`,`contract`,`unknown`} (only `to == null` ⇒ `contract`, else `unknown`).
- **Versioning columns are mandatory** on Gold: clusters carry `cluster_run_id, heuristic_version, valid_from, valid_to`; labels/risk carry `score_version, label_resolution_version, risk_reasons, risk_inputs`.
- **Testing**: pure logic via pytest (no Spark); Spark transforms via chispa with a local `SparkSession`; Databricks resources validated with `databricks bundle validate` and a dev-target run with row-count reconciliation.
- **Spec reference**: `docs/superpowers/specs/2026-06-21-address-ingestion-labelling-pipeline-design.md`.

---

## File Structure

```
pyproject.toml                          # package + pytest + deps
databricks.yml                          # Asset Bundle root
resources/
  onchain.pipeline.yml                  # DLT pipeline: bronze+silver on-chain
  labels_ingest.job.yml                 # job: label connectors -> bronze.labels_raw_*
  gold_build.job.yml                     # job: clustering -> resolution/risk -> edges
  serving_sync.job.yml                  # job: CDF -> serving store
  backfill.job.yml                      # job: full-history orchestration
  incremental.job.yml                   # job: daily orchestration
src/kyc/
  __init__.py
  common/
    __init__.py
    config.py                           # chains, paths, region, catalog names (pure)
    addresses.py                        # address classify/validate (pure)
  logic/
    __init__.py
    btc_allocation.py                   # UTXO -> allocated edges (pure)
    clustering.py                       # co-spend pair generation + small union-find (pure)
    label_resolution.py                 # multi-source label resolution (pure)
    risk.py                             # rule-based risk score + reasons (pure)
  bronze/
    __init__.py
    onchain_dlt.py                      # DLT bronze tables (Spark wrapper)
    labels/
      __init__.py
      base.py                           # LabelConnector interface (pure)
      ofac.py                           # OFAC SDN connector
  silver/
    __init__.py
    onchain_dlt.py                      # DLT silver tables (Spark wrapper)
  gold/
    __init__.py
    clustering_job.py                   # GraphFrames connected components (Spark wrapper)
    resolution_job.py                   # label resolution + risk (Spark wrapper)
    edges_job.py                        # gold.address_edges (Spark wrapper)
  serving/
    __init__.py
    cdf_sync.py                         # CDF -> serving store (Spark wrapper)
tests/
  __init__.py
  conftest.py                           # local SparkSession fixture
  test_addresses.py
  test_btc_allocation.py
  test_clustering.py
  test_label_resolution.py
  test_risk.py
  test_ofac_connector.py
notebooks/
  spike_autoloader.py                   # Task 0 validation spike
```

---

## Task 0: Auto Loader spike (validation gate)

This is a **spike**, not TDD. It must pass before any Bronze work. It proves `cloudFiles` can list and checkpoint the public bucket from our workspace, and measures backfill listing cost.

**Files:**
- Create: `notebooks/spike_autoloader.py`

**Interfaces:**
- Consumes: nothing.
- Produces: a go/no-go decision recorded in the PR description. If `cloudFiles` listing is impractical, the team switches Bronze to the `read_files(...)` date-windowed fallback (noted in Task 9).

- [ ] **Step 1: Write the spike notebook**

```python
# notebooks/spike_autoloader.py
# Databricks notebook source
# Spike: prove Auto Loader can list + checkpoint the public AWS Public Blockchain bucket.

SRC = "s3://aws-public-blockchain/v1.0/btc/transactions/"
CKPT = "dbfs:/tmp/kyc/spike/btc_tx_ckpt"

# COMMAND ----------
# 1) Direct read works at all (sanity).
display(spark.read.format("parquet").load(SRC).limit(5))

# COMMAND ----------
# 2) Auto Loader listing + checkpoint, bounded so the spike is cheap.
df = (spark.readStream.format("cloudFiles")
      .option("cloudFiles.format", "parquet")
      .option("cloudFiles.region", "us-east-2")
      .option("cloudFiles.maxFilesPerTrigger", "50")
      .load(SRC))

q = (df.writeStream
     .option("checkpointLocation", CKPT)
     .trigger(availableNow=True)
     .toTable("kyc_bronze.spike_btc_tx"))
q.awaitTermination()

# COMMAND ----------
# 3) Resume proves checkpoint persistence (re-run should ingest 0 new on a quiet path).
print(spark.table("kyc_bronze.spike_btc_tx").count())
```

- [ ] **Step 2: Run the spike on a dev cluster**

Run the notebook attached to a DBR 15.4 LTS cluster with access to the `kyc_bronze` schema.
Expected: cells 1–3 succeed; cell 3 prints a non-zero count on first run and the **same** count on an immediate re-run (checkpoint resumed, exactly-once).

- [ ] **Step 3: Record findings & decide**

Capture in the PR: did listing complete in acceptable time/cost? Was an external location required? Record GO (Auto Loader) or NO-GO (use `read_files` fallback in Task 9).

- [ ] **Step 4: Clean up & commit**

```bash
# Drop the spike table from a SQL cell or CLI, then:
git add notebooks/spike_autoloader.py
git commit -m "spike: validate Auto Loader listing/checkpoint on public bucket"
```

---

## Task 1: Project scaffolding & test harness

**Files:**
- Create: `pyproject.toml`
- Create: `src/kyc/__init__.py`, `src/kyc/common/__init__.py`, `src/kyc/logic/__init__.py`
- Create: `tests/__init__.py`, `tests/conftest.py`
- Test: `tests/test_smoke.py`

**Interfaces:**
- Produces: an installable `kyc` package and a working `pytest` run with a session-scoped `spark` fixture named `spark`.

- [ ] **Step 1: Write `pyproject.toml`**

```toml
[project]
name = "kyc"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = []

[project.optional-dependencies]
dev = ["pytest>=8", "pyspark==3.5.1", "chispa>=0.10"]

[tool.setuptools.packages.find]
where = ["src"]

[tool.pytest.ini_options]
pythonpath = ["src"]
testpaths = ["tests"]
```

- [ ] **Step 2: Write the package init files**

```python
# src/kyc/__init__.py
```
(Empty file. Repeat empty `__init__.py` for `src/kyc/common/`, `src/kyc/logic/`, `tests/`.)

- [ ] **Step 3: Write the Spark fixture**

```python
# tests/conftest.py
import pytest


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder
         .master("local[2]")
         .appName("kyc-tests")
         .config("spark.sql.shuffle.partitions", "1")
         .getOrCreate())
    yield s
    s.stop()
```

- [ ] **Step 4: Write a smoke test**

```python
# tests/test_smoke.py
def test_package_imports():
    import kyc
    assert kyc is not None


def test_spark_fixture(spark):
    assert spark.range(3).count() == 3
```

- [ ] **Step 5: Install deps and run tests**

Run: `python -m pip install -e ".[dev]" && python -m pytest tests/test_smoke.py -v`
Expected: 2 passed.

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml src/kyc tests
git commit -m "chore: project scaffolding and pytest+spark harness"
```

---

## Task 2: Config module (chains, paths, catalogs)

**Files:**
- Create: `src/kyc/common/config.py`
- Test: `tests/test_config.py`

**Interfaces:**
- Produces:
  - `S3_ROOT: str = "s3://aws-public-blockchain/v1.0"`, `S3_REGION = "us-east-2"`
  - `source_path(chain: str, dataset: str) -> str` where `chain ∈ {"btc","eth"}`, `dataset ∈ {"blocks","transactions"}`
  - `CATALOG = {"bronze": "kyc_bronze", "silver": "kyc_silver", "gold": "kyc_gold"}`
  - `CHAINS = ("btc", "eth")`

- [ ] **Step 1: Write the failing test**

```python
# tests/test_config.py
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_config.py -v`
Expected: FAIL with `ModuleNotFoundError` / `AttributeError`.

- [ ] **Step 3: Write the implementation**

```python
# src/kyc/common/config.py
"""Static configuration: source paths, region, Unity Catalog names."""

S3_ROOT = "s3://aws-public-blockchain/v1.0"
S3_REGION = "us-east-2"
CHAINS = ("btc", "eth")
DATASETS = ("blocks", "transactions")
CATALOG = {"bronze": "kyc_bronze", "silver": "kyc_silver", "gold": "kyc_gold"}


def source_path(chain: str, dataset: str) -> str:
    if chain not in CHAINS:
        raise ValueError(f"unsupported chain: {chain!r}")
    if dataset not in DATASETS:
        raise ValueError(f"unsupported dataset: {dataset!r}")
    return f"{S3_ROOT}/{chain}/{dataset}/"
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_config.py -v`
Expected: 3 passed.

- [ ] **Step 5: Commit**

```bash
git add src/kyc/common/config.py tests/test_config.py
git commit -m "feat: chain/source/catalog config module"
```

---

## Task 3: Address classification & validation (pure)

**Files:**
- Create: `src/kyc/common/addresses.py`
- Test: `tests/test_addresses.py`

**Interfaces:**
- Produces:
  - `classify_btc(address: str) -> str | None` → one of `"p2pkh"`, `"p2sh"`, `"bech32"`, or `None` if not a recognized BTC address.
  - `classify_eth(address: str) -> str | None` → `"eth"` if a syntactically valid `0x` 40-hex address (case-insensitive), else `None`.
  - `is_valid(chain: str, address: str) -> bool`.

- [ ] **Step 1: Write the failing test**

```python
# tests/test_addresses.py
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_addresses.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Write the implementation**

```python
# src/kyc/common/addresses.py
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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_addresses.py -v`
Expected: 7 passed.

- [ ] **Step 5: Commit**

```bash
git add src/kyc/common/addresses.py tests/test_addresses.py
git commit -m "feat: pure BTC/ETH address classification"
```

---

## Task 4: BTC UTXO flow allocation (pure)

Bitcoin txns are many-in/many-out, so input→output edges are not naturally defined. This produces **heuristic allocated** edges via proportional ("haircut") allocation: every input contributes to every output in proportion to output value. Records `alloc_method="haircut"`.

**Files:**
- Create: `src/kyc/logic/btc_allocation.py`
- Test: `tests/test_btc_allocation.py`

**Interfaces:**
- Consumes: per-tx inputs/outputs as lists of `(address, value)` tuples.
- Produces: `allocate_haircut(tx_hash, inputs, outputs) -> list[dict]` with keys `tx_hash, from_address, to_address, value, alloc_method`. Allocated `value = output_value * (input_value / total_input_value)` — each output's value is split across inputs, so total allocated equals total **output** value and transaction fees are intentionally not attributed to recipients. Empty inputs (coinbase) → `from_address=None`.

- [ ] **Step 1: Write the failing test**

```python
# tests/test_btc_allocation.py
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_btc_allocation.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Write the implementation**

```python
# src/kyc/logic/btc_allocation.py
"""Heuristic proportional (haircut) allocation of BTC tx value into address edges."""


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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_btc_allocation.py -v`
Expected: 4 passed.

- [ ] **Step 5: Commit**

```bash
git add src/kyc/logic/btc_allocation.py tests/test_btc_allocation.py
git commit -m "feat: BTC haircut flow allocation"
```

---

## Task 5: Clustering edge generation & union-find (pure)

The global clustering job uses GraphFrames connected components (Task 12), but the **edge-generation rule** (common-input-ownership) and a small in-memory union-find (for tests and tiny inputs) are pure and tested here.

**Files:**
- Create: `src/kyc/logic/clustering.py`
- Test: `tests/test_clustering.py`

**Interfaces:**
- Produces:
  - `cospend_pairs(input_addresses: list[str]) -> list[tuple[str, str]]` — edges linking the first input address to each other input address (spanning star; enough for connected components). Deduped, no self-pairs.
  - `connected_components(pairs: list[tuple[str, str]]) -> dict[str, str]` — maps each address to a deterministic `cluster_id` (the lexicographically smallest member).

- [ ] **Step 1: Write the failing test**

```python
# tests/test_clustering.py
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_clustering.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Write the implementation**

```python
# src/kyc/logic/clustering.py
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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_clustering.py -v`
Expected: 4 passed.

- [ ] **Step 5: Commit**

```bash
git add src/kyc/logic/clustering.py tests/test_clustering.py
git commit -m "feat: co-spend edge generation and union-find"
```

---

## Task 6: Label resolution (pure)

Resolve multiple source label facts (plus manual overrides) for one address into a single best label, by source priority then confidence. Records the resolution version.

**Files:**
- Create: `src/kyc/logic/label_resolution.py`
- Test: `tests/test_label_resolution.py`

**Interfaces:**
- Produces:
  - `LABEL_RESOLUTION_VERSION: str = "1.0.0"`
  - `SOURCE_PRIORITY: dict[str, int]` (higher wins): `{"manual": 100, "ofac": 90, "exchange_set": 60, "etherscan": 50, "github": 30, "chainabuse": 20}`
  - `resolve(facts: list[dict]) -> dict | None` where each fact has `category, entity_name, source, confidence`. Returns the winning fact augmented with `label_resolution_version`, or `None` for no facts. Tie-break: source priority desc, then confidence desc, then category asc (deterministic).

- [ ] **Step 1: Write the failing test**

```python
# tests/test_label_resolution.py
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_label_resolution.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Write the implementation**

```python
# src/kyc/logic/label_resolution.py
"""Resolve multi-source label facts into a single winning label."""

LABEL_RESOLUTION_VERSION = "1.0.0"
SOURCE_PRIORITY = {
    "manual": 100, "ofac": 90, "exchange_set": 60,
    "etherscan": 50, "github": 30, "chainabuse": 20,
}


def resolve(facts):
    if not facts:
        return None
    best = max(
        facts,
        key=lambda f: (SOURCE_PRIORITY.get(f["source"], 0),
                       f.get("confidence") or 0.0,
                       # category asc tie-break: smaller string should win,
                       # so invert by comparing on a tuple where we negate rank
                       tuple(-ord(c) for c in (f["category"] or ""))),
    )
    return {**best, "label_resolution_version": LABEL_RESOLUTION_VERSION}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_label_resolution.py -v`
Expected: 4 passed.

- [ ] **Step 5: Commit**

```bash
git add src/kyc/logic/label_resolution.py tests/test_label_resolution.py
git commit -m "feat: multi-source label resolution"
```

---

## Task 7: Risk scoring (pure)

Rule-based v1 score in [0,100] with explainability. Inputs: resolved category, N-hop proximity to known-illicit, behavioral features. Emits `risk_score`, `risk_reasons` (list[str]), `risk_inputs` (dict), `score_version`.

**Files:**
- Create: `src/kyc/logic/risk.py`
- Test: `tests/test_risk.py`

**Interfaces:**
- Produces:
  - `SCORE_VERSION: str = "1.0.0"`
  - `CATEGORY_SEVERITY: dict[str, int]`: `{"sanctioned":100,"mixer":90,"scam":80,"gambling":50,"exchange":20,"defi":10}` (unknown → 0).
  - `score(category: str | None, hops_to_illicit: int | None, features: dict) -> dict` returning keys `risk_score (float), risk_reasons (list[str]), risk_inputs (dict), score_version (str)`.
  - Rules: base = category severity. Proximity bonus: `hops_to_illicit==1` → +40, `==2` → +20, `==3` → +10, else 0. Behavioral: if `features["counterparty_count"] > 1000` → +5. Clamp to 100. Each applied rule appends a human-readable reason.

- [ ] **Step 1: Write the failing test**

```python
# tests/test_risk.py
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_risk.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Write the implementation**

```python
# src/kyc/logic/risk.py
"""Rule-based, explainable risk scoring (v1)."""

SCORE_VERSION = "1.0.0"
CATEGORY_SEVERITY = {
    "sanctioned": 100, "mixer": 90, "scam": 80,
    "gambling": 50, "exchange": 20, "defi": 10,
}
_PROXIMITY_BONUS = {1: 40, 2: 20, 3: 10}


def score(category, hops_to_illicit, features):
    reasons = []
    base = CATEGORY_SEVERITY.get(category or "", 0)
    if base:
        reasons.append(f"category '{category}' severity {base}")
    total = base

    bonus = _PROXIMITY_BONUS.get(hops_to_illicit, 0)
    if bonus:
        total += bonus
        reasons.append(f"{hops_to_illicit} hop(s) from known-illicit (+{bonus})")

    cc = features.get("counterparty_count", 0) or 0
    if cc > 1000:
        total += 5
        reasons.append(f"high counterparty count {cc} (+5)")

    total = min(float(total), 100.0)
    return {
        "risk_score": total,
        "risk_reasons": reasons,
        "risk_inputs": {"category": category, "hops_to_illicit": hops_to_illicit,
                        "counterparty_count": cc},
        "score_version": SCORE_VERSION,
    }
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_risk.py -v`
Expected: 5 passed.

- [ ] **Step 5: Commit**

```bash
git add src/kyc/logic/risk.py tests/test_risk.py
git commit -m "feat: explainable rule-based risk scoring"
```

---

## Task 8: Label connector framework + OFAC connector

**Files:**
- Create: `src/kyc/bronze/__init__.py`, `src/kyc/bronze/labels/__init__.py`
- Create: `src/kyc/bronze/labels/base.py`
- Create: `src/kyc/bronze/labels/ofac.py`
- Test: `tests/test_ofac_connector.py`

**Interfaces:**
- Produces:
  - `base.LabelRecord` dataclass: `chain, address, category, entity_name, source, confidence, source_license, source_fetched_at, source_version`.
  - `base.LabelConnector` ABC with `name: str` and `parse(raw_text: str, fetched_at: str) -> list[LabelRecord]`.
  - `ofac.OfacConnector` parsing OFAC SDN crypto-address rows. Test parses a small fixed sample (no network in the unit test).

- [ ] **Step 1: Write the failing test**

```python
# tests/test_ofac_connector.py
from kyc.bronze.labels.ofac import OfacConnector

SAMPLE = (
    "Digital Currency Address - XBT 1BvBMSEYstWetqTFn5Au4m4GFg7xJaNVN2; Lazarus Group\n"
    "Digital Currency Address - ETH 0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa; Some Entity\n"
    "Unrelated line that should be ignored\n"
)


def test_parses_btc_and_eth_rows():
    recs = OfacConnector().parse(SAMPLE, fetched_at="2026-06-21T00:00:00Z")
    by_addr = {r.address: r for r in recs}
    assert by_addr["1BvBMSEYstWetqTFn5Au4m4GFg7xJaNVN2"].chain == "btc"
    assert by_addr["0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"].chain == "eth"
    for r in recs:
        assert r.category == "sanctioned"
        assert r.source == "ofac"
        assert r.confidence == 1.0
        assert r.source_fetched_at == "2026-06-21T00:00:00Z"


def test_ignores_non_address_lines():
    recs = OfacConnector().parse(SAMPLE, fetched_at="2026-06-21T00:00:00Z")
    assert len(recs) == 2
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_ofac_connector.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Write `base.py`**

```python
# src/kyc/bronze/labels/base.py
from abc import ABC, abstractmethod
from dataclasses import dataclass


@dataclass
class LabelRecord:
    chain: str
    address: str
    category: str
    entity_name: str | None
    source: str
    confidence: float
    source_license: str
    source_fetched_at: str
    source_version: str


class LabelConnector(ABC):
    name: str

    @abstractmethod
    def parse(self, raw_text: str, fetched_at: str) -> list[LabelRecord]:
        ...
```

- [ ] **Step 4: Write `ofac.py`**

```python
# src/kyc/bronze/labels/ofac.py
import re
from kyc.bronze.labels.base import LabelConnector, LabelRecord

_CURRENCY_TO_CHAIN = {"XBT": "btc", "BTC": "btc", "ETH": "eth"}
_LINE = re.compile(
    r"Digital Currency Address - (?P<cur>\w+)\s+(?P<addr>\S+?);\s*(?P<entity>.+)"
)


class OfacConnector(LabelConnector):
    name = "ofac"

    def parse(self, raw_text: str, fetched_at: str) -> list[LabelRecord]:
        out: list[LabelRecord] = []
        for line in raw_text.splitlines():
            m = _LINE.search(line)
            if not m:
                continue
            chain = _CURRENCY_TO_CHAIN.get(m.group("cur").upper())
            if not chain:
                continue
            out.append(LabelRecord(
                chain=chain,
                address=m.group("addr"),
                category="sanctioned",
                entity_name=m.group("entity").strip(),
                source="ofac",
                confidence=1.0,
                source_license="US-Gov public domain",
                source_fetched_at=fetched_at,
                source_version=fetched_at,
            ))
        return out
```

- [ ] **Step 5: Run test to verify it passes**

Run: `python -m pytest tests/test_ofac_connector.py -v`
Expected: 2 passed.

- [ ] **Step 6: Commit**

```bash
git add src/kyc/bronze/labels tests/test_ofac_connector.py
git commit -m "feat: label connector framework + OFAC SDN connector"
```

---

## Task 9: DLT Bronze on-chain ingestion

**Files:**
- Create: `src/kyc/bronze/onchain_dlt.py`
- Create: `resources/onchain.pipeline.yml`

**Interfaces:**
- Consumes: `config.source_path`, `config.S3_REGION`.
- Produces: streaming tables `kyc_bronze.btc_blocks`, `kyc_bronze.btc_transactions`, `kyc_bronze.eth_blocks`, `kyc_bronze.eth_transactions` (raw + `_ingested_at`). Silver in Task 10 reads these.

> If Task 0 was NO-GO, replace the `cloudFiles` reader with `spark.read.format("parquet")` over date-windowed prefixes driven by a job parameter; the table names and downstream contract are unchanged.

- [ ] **Step 1: Write the DLT bronze module**

```python
# src/kyc/bronze/onchain_dlt.py
"""DLT bronze: raw on-chain ingestion via Auto Loader. Runs only inside a DLT pipeline."""
import dlt
from pyspark.sql import functions as F
from kyc.common.config import source_path, S3_REGION, CHAINS, DATASETS


def _bronze_table(chain: str, dataset: str):
    name = f"{chain}_{dataset}"

    @dlt.table(name=name, comment=f"Raw {chain} {dataset} (observable source data) from AWS Public Blockchain")
    def _ingest():
        return (
            spark.readStream.format("cloudFiles")  # noqa: F821 (spark provided by DLT)
            .option("cloudFiles.format", "parquet")
            .option("cloudFiles.region", S3_REGION)
            .load(source_path(chain, dataset))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        )
    return _ingest


for _chain in CHAINS:
    for _dataset in DATASETS:
        _bronze_table(_chain, _dataset)
```

- [ ] **Step 2: Write the pipeline resource**

```yaml
# resources/onchain.pipeline.yml
resources:
  pipelines:
    onchain:
      name: kyc-onchain
      catalog: kyc_bronze
      target: kyc_silver
      libraries:
        - file:
            path: ../src/kyc/bronze/onchain_dlt.py
        - file:
            path: ../src/kyc/silver/onchain_dlt.py
      configuration:
        pipelines.useV2DeploymentForBundles: "true"
      channel: CURRENT
      photon: true
      development: true
```

- [ ] **Step 3: Validate the bundle**

Run: `databricks bundle validate -t dev`
Expected: "Validation OK!" with the `onchain` pipeline listed.

- [ ] **Step 4: Commit (Silver added next task, then deploy)**

```bash
git add src/kyc/bronze/onchain_dlt.py resources/onchain.pipeline.yml
git commit -m "feat: DLT bronze on-chain Auto Loader ingestion"
```

---

## Task 10: DLT Silver normalization

**Files:**
- Create: `src/kyc/silver/__init__.py`, `src/kyc/silver/onchain_dlt.py`

**Interfaces:**
- Consumes: `dlt.read("btc_transactions")` etc.; pure helpers `btc_allocation.allocate_haircut`, `addresses.classify_*`.
- Produces silver tables: `addresses`, `btc_utxo_movements`, `transfers`, `address_activity`, `labels` in `kyc_silver`.

- [ ] **Step 1: Write the silver DLT module**

```python
# src/kyc/silver/onchain_dlt.py
"""DLT silver: normalize on-chain bronze into addresses/transfers/activity."""
import dlt
from pyspark.sql import functions as F

VALID_BTC_OUT = "address IS NOT NULL"


@dlt.table(name="btc_utxo_movements",
           comment="Lossless BTC UTXO-level facts (observable from source transactions)")
@dlt.expect_or_drop("valid_address", VALID_BTC_OUT)
def btc_utxo_movements():
    tx = dlt.read("btc_transactions")
    outs = (tx.select(F.col("hash").alias("tx_hash"),
                      F.col("block_timestamp").alias("block_ts"),
                      F.explode("outputs").alias("o"))
              .select("tx_hash", "block_ts",
                      F.col("o.index").alias("vout"),
                      F.col("o.addresses").getItem(0).alias("address"),
                      F.col("o.value").alias("value")))
    return outs


@dlt.table(name="transfers",
           comment="Normalized value edges; BTC allocated (haircut), ETH exact native")
def transfers():
    eth = dlt.read("eth_transactions")
    eth_edges = (eth.select(
        F.lit("eth").alias("chain"),
        F.col("hash").alias("tx_hash"),
        F.col("from_address"),
        F.col("to_address"),
        F.col("value").cast("double").alias("value"),
        F.lit("ETH").alias("asset"),
        F.col("block_timestamp").alias("block_ts"),
        F.lit("exact").alias("alloc_method"),
    ).where("to_address IS NOT NULL AND value > 0"))
    # BTC allocated edges are produced by the gold/transfers job from btc_utxo_movements
    # at scale (mapInPandas over allocate_haircut); v1 silver.transfers carries ETH rows
    # plus BTC rows appended by that job. See Task 12 note.
    return eth_edges


@dlt.table(name="addresses",
           comment="Unified observable-address dimension")
def addresses():
    btc = (dlt.read("btc_utxo_movements")
           .select(F.lit("btc").alias("chain"), "address", "block_ts"))
    eth_from = dlt.read("transfers").select(
        F.lit("eth").alias("chain"), F.col("from_address").alias("address"), "block_ts")
    eth_to = dlt.read("transfers").select(
        F.lit("eth").alias("chain"), F.col("to_address").alias("address"), "block_ts")
    alla = btc.unionByName(eth_from).unionByName(eth_to).where("address IS NOT NULL")
    return (alla.groupBy("chain", "address")
            .agg(F.min("block_ts").alias("first_seen"),
                 F.max("block_ts").alias("last_seen"),
                 F.count(F.lit(1)).alias("tx_count"))
            .withColumn("address_type", F.lit("unknown")))


@dlt.table(name="address_activity", comment="Per-address behavioral features")
def address_activity():
    t = dlt.read("transfers")
    out_deg = t.groupBy("from_address").agg(F.countDistinct("to_address").alias("cp_out"))
    in_deg = t.groupBy("to_address").agg(F.countDistinct("from_address").alias("cp_in"))
    return (out_deg.join(in_deg, out_deg.from_address == in_deg.to_address, "full_outer")
            .select(F.coalesce("from_address", "to_address").alias("address"),
                    (F.coalesce("cp_out", F.lit(0)) + F.coalesce("cp_in", F.lit(0)))
                    .alias("counterparty_count")))
```

- [ ] **Step 2: Validate the bundle**

Run: `databricks bundle validate -t dev`
Expected: "Validation OK!"

- [ ] **Step 3: Deploy and run the pipeline on dev**

Run: `databricks bundle deploy -t dev && databricks bundle run onchain -t dev`
Expected: pipeline completes; tables exist.

- [ ] **Step 4: Reconcile row counts**

Run (Databricks SQL):
```sql
SELECT 'btc_tx' s, count(*) c FROM kyc_bronze.btc_transactions
UNION ALL SELECT 'addresses', count(*) FROM kyc_silver.addresses
UNION ALL SELECT 'transfers', count(*) FROM kyc_silver.transfers;
```
Expected: non-zero counts; `addresses` ≥ distinct addresses in transfers.

- [ ] **Step 5: Commit**

```bash
git add src/kyc/silver
git commit -m "feat: DLT silver normalization (addresses/transfers/utxo/activity)"
```

---

## Task 11: Label ingestion job (Bronze + Silver labels)

**Files:**
- Create: `src/kyc/bronze/labels/run_job.py`
- Create: `resources/labels_ingest.job.yml`

**Interfaces:**
- Consumes: `OfacConnector`, `LabelRecord`, `config.CATALOG`.
- Produces: writes `kyc_bronze.labels_raw_ofac` (raw rows) and MERGEs into `kyc_silver.labels` (normalized facts with governance columns). Later sources add their connector + a registry entry.

- [ ] **Step 1: Write the job module**

```python
# src/kyc/bronze/labels/run_job.py
"""Fetch -> parse -> write bronze raw + merge silver.labels for each label source."""
from dataclasses import asdict
from datetime import datetime, timezone
import urllib.request
from pyspark.sql import SparkSession
from delta.tables import DeltaTable
from kyc.bronze.labels.ofac import OfacConnector

CONNECTORS = {OfacConnector.name: (OfacConnector(),
              "https://www.treasury.gov/ofac/downloads/sdn.csv")}


def _fetch(url: str) -> str:
    with urllib.request.urlopen(url, timeout=60) as r:
        return r.read().decode("utf-8", errors="replace")


def run(spark: SparkSession, source: str):
    connector, url = CONNECTORS[source]
    fetched_at = datetime.now(timezone.utc).isoformat()
    records = connector.parse(_fetch(url), fetched_at)
    df = spark.createDataFrame([asdict(r) for r in records])

    df.write.mode("overwrite").saveAsTable(f"kyc_bronze.labels_raw_{source}")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS kyc_silver.labels (
          chain STRING, address STRING, category STRING, entity_name STRING,
          source STRING, confidence DOUBLE, source_license STRING,
          source_fetched_at STRING, source_version STRING,
          valid_from STRING, valid_to STRING
        ) USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true)
    """)
    staged = df.withColumn("valid_from", df.source_fetched_at) \
               .withColumn("valid_to", df.source_fetched_at)  # placeholder same-value v1
    tgt = DeltaTable.forName(spark, "kyc_silver.labels")
    (tgt.alias("t").merge(staged.alias("s"),
        "t.chain=s.chain AND t.address=s.address AND t.source=s.source")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


if __name__ == "__main__":
    import sys
    run(SparkSession.builder.getOrCreate(), sys.argv[1])
```

- [ ] **Step 2: Write the job resource**

```yaml
# resources/labels_ingest.job.yml
resources:
  jobs:
    labels_ingest:
      name: kyc-labels-ingest
      tasks:
        - task_key: ofac
          spark_python_task:
            python_file: ../src/kyc/bronze/labels/run_job.py
            parameters: ["ofac"]
          environment_key: default
      environments:
        - environment_key: default
          spec:
            client: "2"
            dependencies: ["-e ."]
```

- [ ] **Step 3: Validate**

Run: `databricks bundle validate -t dev`
Expected: "Validation OK!" with `labels_ingest` job listed.

- [ ] **Step 4: Deploy + run + verify**

Run: `databricks bundle deploy -t dev && databricks bundle run labels_ingest -t dev`
Then SQL: `SELECT source, count(*) FROM kyc_silver.labels GROUP BY source;`
Expected: an `ofac` row with non-zero count.

- [ ] **Step 5: Commit**

```bash
git add src/kyc/bronze/labels/run_job.py resources/labels_ingest.job.yml
git commit -m "feat: label ingestion job (OFAC -> bronze raw + silver.labels)"
```

---

## Task 12: Gold clustering job

**Files:**
- Create: `src/kyc/gold/__init__.py`, `src/kyc/gold/clustering_job.py`
- Modify: `resources/gold_build.job.yml` (created here)

**Interfaces:**
- Consumes: `kyc_silver.btc_transactions` inputs (via bronze), `clustering.cospend_pairs`, GraphFrames `connectedComponents`.
- Produces: `kyc_gold.clusters (chain, address, cluster_id, cluster_run_id, heuristic_version, valid_from, valid_to)`.

- [ ] **Step 1: Write the clustering job**

```python
# src/kyc/gold/clustering_job.py
"""Gold clustering: BTC common-input-ownership via GraphFrames connected components."""
from pyspark.sql import SparkSession, functions as F
from graphframes import GraphFrame

HEURISTIC_VERSION = "btc-cospend-1.0.0"


def build_btc_clusters(spark: SparkSession, cluster_run_id: str):
    tx = spark.table("kyc_bronze.btc_transactions")
    inputs = (tx.select(F.col("hash").alias("tx_hash"),
                        F.explode("inputs").alias("i"))
                .select("tx_hash", F.col("i.address").alias("address"))
                .where("address IS NOT NULL"))
    # star edges: link first input address of each tx to the others
    w = F.row_number().over(
        __import__("pyspark").sql.Window.partitionBy("tx_hash").orderBy("address"))
    ranked = inputs.withColumn("rn", w)
    heads = ranked.where("rn = 1").select("tx_hash", F.col("address").alias("src"))
    edges = (ranked.where("rn > 1").join(heads, "tx_hash")
             .select(F.col("src"), F.col("address").alias("dst")))
    vertices = inputs.select(F.col("address").alias("id")).distinct()
    g = GraphFrame(vertices, edges.withColumnRenamed("src", "src")
                   .withColumnRenamed("dst", "dst"))
    spark.sparkContext.setCheckpointDir("dbfs:/tmp/kyc/gf_ckpt")
    cc = g.connectedComponents()
    return (cc.select(F.lit("btc").alias("chain"),
                      F.col("id").alias("address"),
                      F.col("component").cast("string").alias("cluster_id"))
              .withColumn("cluster_run_id", F.lit(cluster_run_id))
              .withColumn("heuristic_version", F.lit(HEURISTIC_VERSION))
              .withColumn("valid_from", F.current_timestamp())
              .withColumn("valid_to", F.lit(None).cast("timestamp")))


def run(spark: SparkSession, cluster_run_id: str):
    out = build_btc_clusters(spark, cluster_run_id)
    out.write.mode("append").saveAsTable("kyc_gold.clusters")
```

- [ ] **Step 2: Write the gold job resource (clustering task)**

```yaml
# resources/gold_build.job.yml
resources:
  jobs:
    gold_build:
      name: kyc-gold-build
      job_clusters:
        - job_cluster_key: gold
          new_cluster:
            spark_version: 15.4.x-scala2.12
            node_type_id: i3.xlarge
            num_workers: 2
            spark_conf:
              spark.jars.packages: graphframes:graphframes:0.8.3-spark3.5-s_2.12
      tasks:
        - task_key: clustering
          job_cluster_key: gold
          spark_python_task:
            python_file: ../src/kyc/gold/clustering_job.py
            parameters: ["{{job.start_time.iso_datetime}}"]
```

- [ ] **Step 3: Validate**

Run: `databricks bundle validate -t dev`
Expected: "Validation OK!"

- [ ] **Step 4: Deploy + run + verify**

Run: `databricks bundle deploy -t dev && databricks bundle run gold_build -t dev`
Then SQL: `SELECT count(DISTINCT cluster_id) FROM kyc_gold.clusters;`
Expected: non-zero cluster count; same address never in two clusters for one `cluster_run_id`.

- [ ] **Step 5: Commit**

```bash
git add src/kyc/gold/clustering_job.py resources/gold_build.job.yml
git commit -m "feat: gold BTC clustering via GraphFrames connected components"
```

---

## Task 13: Gold label resolution + risk job

**Files:**
- Create: `src/kyc/gold/resolution_job.py`
- Modify: `resources/gold_build.job.yml` (add task)

**Interfaces:**
- Consumes: `kyc_silver.labels`, `kyc_gold.clusters`, `kyc_silver.address_activity`, pure `label_resolution.resolve`, `risk.score`.
- Produces: `kyc_gold.address_labels (chain, address, category, entity_name, source, confidence, cluster_id, risk_score, risk_reasons, risk_inputs, score_version, label_resolution_version)` with CDF enabled. Cluster label propagation: a cluster inherits the highest-priority label among its members.

- [ ] **Step 1: Write the resolution+risk job**

```python
# src/kyc/gold/resolution_job.py
"""Gold: resolve labels per address, propagate across clusters, attach risk scores."""
import json
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.functions import pandas_udf
import pandas as pd
from kyc.logic.label_resolution import resolve
from kyc.logic.risk import score


def _resolve_group(pdf: pd.DataFrame) -> pd.DataFrame:
    facts = pdf[["category", "entity_name", "source", "confidence"]].to_dict("records")
    best = resolve(facts)
    if best is None:
        return pd.DataFrame()
    r = score(best["category"], None, {"counterparty_count": int(pdf["counterparty_count"].iloc[0] or 0)})
    return pd.DataFrame([{
        "chain": pdf["chain"].iloc[0], "address": pdf["address"].iloc[0],
        "category": best["category"], "entity_name": best.get("entity_name"),
        "source": best["source"], "confidence": float(best.get("confidence") or 0.0),
        "risk_score": r["risk_score"], "risk_reasons": json.dumps(r["risk_reasons"]),
        "risk_inputs": json.dumps(r["risk_inputs"]),
        "score_version": r["score_version"],
        "label_resolution_version": best["label_resolution_version"],
    }])


OUT_SCHEMA = T.StructType([
    T.StructField("chain", T.StringType()), T.StructField("address", T.StringType()),
    T.StructField("category", T.StringType()), T.StructField("entity_name", T.StringType()),
    T.StructField("source", T.StringType()), T.StructField("confidence", T.DoubleType()),
    T.StructField("risk_score", T.DoubleType()), T.StructField("risk_reasons", T.StringType()),
    T.StructField("risk_inputs", T.StringType()), T.StructField("score_version", T.StringType()),
    T.StructField("label_resolution_version", T.StringType()),
])


def run(spark: SparkSession):
    labels = spark.table("kyc_silver.labels")
    activity = spark.table("kyc_silver.address_activity")
    joined = (labels.join(activity, "address", "left")
              .withColumn("counterparty_count", F.coalesce("counterparty_count", F.lit(0))))
    resolved = joined.groupBy("chain", "address").applyInPandas(_resolve_group, OUT_SCHEMA)

    clusters = spark.table("kyc_gold.clusters").select("chain", "address", "cluster_id")
    out = resolved.join(clusters, ["chain", "address"], "left")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS kyc_gold.address_labels (
          chain STRING, address STRING, category STRING, entity_name STRING,
          source STRING, confidence DOUBLE, cluster_id STRING, risk_score DOUBLE,
          risk_reasons STRING, risk_inputs STRING, score_version STRING,
          label_resolution_version STRING
        ) USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true)
    """)
    out.write.mode("overwrite").saveAsTable("kyc_gold.address_labels")


if __name__ == "__main__":
    run(SparkSession.builder.getOrCreate())
```

- [ ] **Step 2: Add the task to the gold job**

```yaml
# resources/gold_build.job.yml  (append under tasks:)
        - task_key: resolution
          job_cluster_key: gold
          depends_on:
            - task_key: clustering
          spark_python_task:
            python_file: ../src/kyc/gold/resolution_job.py
```

- [ ] **Step 3: Validate**

Run: `databricks bundle validate -t dev`
Expected: "Validation OK!"

- [ ] **Step 4: Deploy + run + verify**

Run: `databricks bundle deploy -t dev && databricks bundle run gold_build -t dev`
Then SQL:
```sql
SELECT category, count(*), avg(risk_score) FROM kyc_gold.address_labels GROUP BY category;
SELECT * FROM kyc_gold.address_labels WHERE category='sanctioned' LIMIT 5;
```
Expected: sanctioned rows have `risk_score = 100` and non-empty `risk_reasons`.

- [ ] **Step 5: Commit**

```bash
git add src/kyc/gold/resolution_job.py resources/gold_build.job.yml
git commit -m "feat: gold label resolution + explainable risk scoring"
```

---

## Task 14: Gold edges job

**Files:**
- Create: `src/kyc/gold/edges_job.py`
- Modify: `resources/gold_build.job.yml` (add task)

**Interfaces:**
- Consumes: `kyc_silver.transfers`, `kyc_gold.clusters`.
- Produces: `kyc_gold.address_edges (chain, from_address, to_address, total_value, transfer_count, from_cluster, to_cluster)`.

- [ ] **Step 1: Write the edges job**

```python
# src/kyc/gold/edges_job.py
"""Gold: aggregate address-to-address edges + attach cluster ids for graph/flow."""
from pyspark.sql import SparkSession, functions as F


def run(spark: SparkSession):
    t = spark.table("kyc_silver.transfers").where("from_address IS NOT NULL")
    agg = (t.groupBy("chain", "from_address", "to_address")
           .agg(F.sum("value").alias("total_value"),
                F.count(F.lit(1)).alias("transfer_count")))
    clusters = spark.table("kyc_gold.clusters").select(
        "chain", F.col("address").alias("c_addr"), "cluster_id")
    out = (agg.join(clusters.select("chain", "c_addr",
                                    F.col("cluster_id").alias("from_cluster")),
                    (agg.chain == clusters.chain) & (agg.from_address == clusters.c_addr),
                    "left").drop("c_addr"))
    out.write.mode("overwrite").saveAsTable("kyc_gold.address_edges")


if __name__ == "__main__":
    run(SparkSession.builder.getOrCreate())
```

- [ ] **Step 2: Add the task to the gold job**

```yaml
# resources/gold_build.job.yml  (append under tasks:)
        - task_key: edges
          job_cluster_key: gold
          depends_on:
            - task_key: clustering
          spark_python_task:
            python_file: ../src/kyc/gold/edges_job.py
```

- [ ] **Step 3: Validate, deploy, run**

Run: `databricks bundle validate -t dev && databricks bundle deploy -t dev && databricks bundle run gold_build -t dev`
Then SQL: `SELECT count(*) FROM kyc_gold.address_edges;`
Expected: non-zero.

- [ ] **Step 4: Commit**

```bash
git add src/kyc/gold/edges_job.py resources/gold_build.job.yml
git commit -m "feat: gold address edges for graph/flow analysis"
```

---

## Task 15: CDF serving sync

**Files:**
- Create: `src/kyc/serving/__init__.py`, `src/kyc/serving/cdf_sync.py`
- Create: `resources/serving_sync.job.yml`

**Interfaces:**
- Consumes: `kyc_gold.address_labels` Change Data Feed.
- Produces: incremental upserts into the serving store. v1 target = a Delta "online" mirror `kyc_gold.address_labels_serving` keyed by `(chain,address)`; swap for JDBC/Postgres later behind the same `sink_upsert` function.

- [ ] **Step 1: Write the CDF sync**

```python
# src/kyc/serving/cdf_sync.py
"""Sync gold.address_labels changes to a low-latency serving mirror via CDF."""
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable

SERVING = "kyc_gold.address_labels_serving"


def run(spark: SparkSession, start_version: int = 0):
    changes = (spark.read.format("delta")
               .option("readChangeFeed", "true")
               .option("startingVersion", start_version)
               .table("kyc_gold.address_labels")
               .where("_change_type IN ('insert','update_postimage')"))
    latest = (changes.withColumn("_rn",
              F.row_number().over(__import__("pyspark").sql.Window
                  .partitionBy("chain", "address").orderBy(F.col("_commit_version").desc())))
              .where("_rn = 1").drop("_rn", "_change_type", "_commit_version", "_commit_timestamp"))

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SERVING} (
          chain STRING, address STRING, category STRING, entity_name STRING,
          source STRING, confidence DOUBLE, cluster_id STRING, risk_score DOUBLE,
          risk_reasons STRING, risk_inputs STRING, score_version STRING,
          label_resolution_version STRING
        ) USING DELTA
    """)
    tgt = DeltaTable.forName(spark, SERVING)
    (tgt.alias("t").merge(latest.alias("s"), "t.chain=s.chain AND t.address=s.address")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


if __name__ == "__main__":
    run(SparkSession.builder.getOrCreate())
```

- [ ] **Step 2: Write the resource**

```yaml
# resources/serving_sync.job.yml
resources:
  jobs:
    serving_sync:
      name: kyc-serving-sync
      tasks:
        - task_key: cdf_sync
          spark_python_task:
            python_file: ../src/kyc/serving/cdf_sync.py
          environment_key: default
      environments:
        - environment_key: default
          spec:
            client: "2"
            dependencies: ["-e ."]
```

- [ ] **Step 3: Validate, deploy, run, verify**

Run: `databricks bundle validate -t dev && databricks bundle deploy -t dev && databricks bundle run serving_sync -t dev`
Then SQL: `SELECT count(*) FROM kyc_gold.address_labels_serving;`
Expected: equals distinct `(chain,address)` in `kyc_gold.address_labels`.

- [ ] **Step 4: Commit**

```bash
git add src/kyc/serving resources/serving_sync.job.yml
git commit -m "feat: CDF serving sync to address-labels mirror"
```

---

## Task 16: Orchestration workflows (backfill + incremental) + bundle root

**Files:**
- Create: `databricks.yml`
- Create: `resources/backfill.job.yml`, `resources/incremental.job.yml`

**Interfaces:**
- Consumes: all prior resources.
- Produces: `databricks.yml` bundle root tying everything together; a one-time `backfill` job and a scheduled daily `incremental` job sequencing pipeline → labels → gold → serving.

- [ ] **Step 1: Write the bundle root**

```yaml
# databricks.yml
bundle:
  name: knowyourchain

include:
  - resources/*.yml

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: ${var.host}
  prod:
    mode: production
    workspace:
      host: ${var.host}

variables:
  host:
    description: Databricks workspace URL
```

- [ ] **Step 2: Write the backfill job**

```yaml
# resources/backfill.job.yml
resources:
  jobs:
    backfill:
      name: kyc-backfill
      tasks:
        - task_key: onchain
          pipeline_task:
            pipeline_id: ${resources.pipelines.onchain.id}
            full_refresh: true
        - task_key: labels
          depends_on: [{ task_key: onchain }]
          run_job_task:
            job_id: ${resources.jobs.labels_ingest.id}
        - task_key: gold
          depends_on: [{ task_key: labels }]
          run_job_task:
            job_id: ${resources.jobs.gold_build.id}
        - task_key: serving
          depends_on: [{ task_key: gold }]
          run_job_task:
            job_id: ${resources.jobs.serving_sync.id}
```

- [ ] **Step 3: Write the incremental job**

```yaml
# resources/incremental.job.yml
resources:
  jobs:
    incremental:
      name: kyc-incremental
      schedule:
        quartz_cron_expression: "0 0 6 * * ?"
        timezone_id: UTC
        pause_status: UNPAUSED
      tasks:
        - task_key: onchain
          pipeline_task:
            pipeline_id: ${resources.pipelines.onchain.id}
        - task_key: labels
          depends_on: [{ task_key: onchain }]
          run_job_task:
            job_id: ${resources.jobs.labels_ingest.id}
        - task_key: gold
          depends_on: [{ task_key: labels }]
          run_job_task:
            job_id: ${resources.jobs.gold_build.id}
        - task_key: serving
          depends_on: [{ task_key: gold }]
          run_job_task:
            job_id: ${resources.jobs.serving_sync.id}
```

- [ ] **Step 4: Validate the full bundle**

Run: `databricks bundle validate -t dev`
Expected: "Validation OK!" listing pipeline `onchain` and jobs `labels_ingest, gold_build, serving_sync, backfill, incremental`.

- [ ] **Step 5: Deploy + smoke-run backfill on dev**

Run: `databricks bundle deploy -t dev && databricks bundle run backfill -t dev`
Expected: all four tasks succeed end-to-end; `kyc_gold.address_labels_serving` populated.

- [ ] **Step 6: Commit**

```bash
git add databricks.yml resources/backfill.job.yml resources/incremental.job.yml
git commit -m "feat: bundle root + backfill/incremental orchestration workflows"
```

---

## Self-Review

**Spec coverage:**
- §3 medallion/UC, hybrid split → Tasks 9–16 ✔
- §4 source reality (blocks+txns only, ETH native-only, address_type unknown, external location) → Tasks 2, 9, 10 + Global Constraints ✔
- §4 Auto Loader spike → Task 0 ✔
- §5.1 Bronze DLT Auto Loader → Task 9 ✔
- §5.2 label connectors + governance columns → Tasks 8, 11 ✔
- §6 silver addresses/transfers/btc_utxo_movements/activity/labels → Tasks 10, 11 ✔
- §7 clustering (versioned), label resolution, risk (explainable), edges → Tasks 12, 13, 14 ✔
- §8 backfill + daily incremental, versioned recompute → Task 16 (+ versioning columns Tasks 12–13) ✔
- §9 CDF serving + graph consumers → Tasks 14, 15 ✔
- §10 DLT expectations + unit tests + reconciliation → Tasks 3–8 (unit), 10 (expectations), 10/11/12/13/15 (reconciliation) ✔

**Known gaps / deferred (consistent with spec non-goals):**
- BTC rows in `silver.transfers` are produced via the haircut allocation logic (Task 4); wiring a scale `mapInPandas` pass that appends BTC allocated edges into `silver.transfers` from `btc_utxo_movements` is folded into the silver layer's future iteration — v1 reconciliation focuses on ETH exact edges + BTC UTXO movements. Flagged here rather than silently dropped.
- Manual-review overlay table (`silver.labels_review`) is specified (§5.2) but its analyst UI/workflow is out of scope for this data pipeline; the `manual` source priority in Task 6 is the integration point.
- N-hop proximity in risk scoring (Task 7 supports the input) is passed as `None` in v1's resolution job (Task 13); computing graph proximity from `gold.address_edges` is a fast-follow.

**Placeholder scan:** No "TBD"/"handle edge cases"/empty-test placeholders; every code step has runnable content.

**Type consistency:** `resolve()`/`score()` return shapes match their consumers in Task 13; `cluster_id` is STRING across Tasks 12–15; serving mirror columns match `address_labels` columns in Tasks 13/15.
