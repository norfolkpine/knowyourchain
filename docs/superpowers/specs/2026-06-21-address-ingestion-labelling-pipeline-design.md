# KnowYourChain — Address Ingestion & Labelling Pipeline (Design)

- **Date**: 2026-06-21
- **Status**: Approved design (pre-implementation)
- **Scope**: v1 foundation pipeline — ingest on-chain addresses and attach labels.

## 1. Purpose & context

KnowYourChain is a Chainalysis-style blockchain address-intelligence platform. This
document specifies its **foundation data pipeline**: ingest **all addresses observable from
supported source transactions**, normalize them, and attach labels (category tags, named
attribution, risk score,
and entity clustering). Downstream platform features (investigations UI, flow tracing,
alerting) build on the Gold tables this pipeline produces.

## 2. Goals & non-goals

### Goals (v1)
- Ingest full history + ongoing daily updates of **Bitcoin** and **Ethereum** data from the
  [AWS Public Blockchain dataset](https://registry.opendata.aws/aws-public-blockchain/).
- Derive a unified, cross-chain **address dimension**.
- Attach **category tags**, **named attribution**, **risk scores**, and **cluster IDs**,
  seeded from **public/OSINT label sources**.
- Produce queryable **Gold Delta tables**, sync a serving store for low-latency address
  lookups, and emit **graph/flow-ready edge tables**.
- Be **extensible** to additional chains (Solana, Tron, EVM L2s) without re-architecting.

### Non-goals (v1 — designed-for, not built)
- ML-based label propagation / classification (rule-based scoring only in v1).
- Non-BTC/ETH chain connectors.
- Near-real-time / low-latency streaming (daily incremental is sufficient).
- ERC-20 / token-transfer and internal-transaction (trace) ingestion for ETH — see §4.

## 3. Architecture overview

A medallion lakehouse on **Unity Catalog**, split by paradigm (Approach C — hybrid):

```
                          ┌─────────── BRONZE (raw) ───────────┐
AWS Public Blockchain S3 ─┤ DLT + Auto Loader (cloudFiles)     │
(us-east-2, Parquet:      │   bronze.btc_blocks/_transactions  │
 btc/, eth/ blocks+txns)  │   bronze.eth_blocks/_transactions  │
OSINT label sources ──────┤ Plain PySpark connector jobs       │
(OFAC, Etherscan, etc.)   │   bronze.labels_raw_<source>       │
                          └────────────────────────────────────┘
                                          │
        ┌──────────── SILVER (normalized, DLT) ─────────────┐
        │ silver.addresses        (unified address dim)     │
        │ silver.transfers        (normalized value edges)  │
        │ silver.address_activity (per-address features)    │
        │ silver.labels           (normalized label facts)  │
        └───────────────────────────────────────────────────┘
                                          │
        ┌──────────── GOLD (plain Spark jobs) ──────────────┐
        │ gold.clusters       (entity clustering)           │
        │ gold.address_labels (resolved label per address)  │
        │ gold.address_edges  (graph/flow edges)            │
        └───────────────────────────────────────────────────┘
                                          │
                CDC (Delta Change Data Feed) → API serving store
                + Databricks SQL / graph consumers
```

Catalogs/schemas: `kyc_bronze`, `kyc_silver`, `kyc_gold` (one catalog with these schemas,
or three catalogs — decided at implementation per workspace conventions).

- **On-chain ingestion** uses Lakeflow Declarative Pipelines (DLT) + Auto Loader.
- **Label ingestion, clustering, and risk scoring** are plain PySpark jobs reading/writing
  Delta (these are iterative/graph workloads that don't fit DLT's declarative streaming).
- **Databricks Workflows** orchestrates the DAG (one backfill workflow + one daily
  incremental workflow).

## 4. Source reality: what the AWS dataset does and does NOT contain

The AWS Public Blockchain dataset (`s3://aws-public-blockchain/v1.0/`, region **us-east-2**,
Parquet) provides **`blocks` and `transactions` only**, for **btc** and **eth**. There is
no addresses table, no Ethereum event logs/receipts, and no traces. Implications:

- **BTC**: addresses live in the nested `inputs`/`outputs` of `transactions`. We explode
  them out. Co-spend (common-input-ownership) clustering is possible because inputs are
  present.
- **ETH**:
  - The `transactions` table yields **native-ETH** value transfers and `from`/`to` only.
  - **ERC-20 / stablecoin token transfers (USDT, USDC, etc.) are NOT available** (they live
    in event logs, which are not in this dataset). v1 `silver.transfers` is therefore
    **native-ETH only**. Token-transfer ingestion is a **deferred new source** (archive-node
    log decoding or a third-party dataset).
  - **Internal transactions (traces) are NOT available** either.
  - **EOA vs. contract cannot be determined reliably** from transactions alone (requires
    bytecode/receipts). v1 infers only the clear case (`to == null` ⇒ contract creation);
    `address_type` otherwise = `unknown`.

### Coverage caveat ("observable addresses")
We ingest only addresses **observable from supported source transactions**. The following
are **systematically missed** in v1 and must not be implied as covered:
- ETH contracts with no direct externally-originated tx exposure.
- Token-only addresses (activity exists only in ERC-20 logs, which we don't ingest).
- Internal-only activity (value moved solely via traces/internal calls).
This phrasing ("observable addresses") is used throughout instead of "all addresses".

### Prerequisite
Register the public bucket as a read-only **Unity Catalog external location**:
```sql
CREATE EXTERNAL LOCATION IF NOT EXISTS aws_public_blockchain
  URL 's3://aws-public-blockchain/'
  WITH (STORAGE CREDENTIAL <credential>);
```
Workspace must allow outbound access to S3 in **us-east-2**. No bucket credentials needed
(public), but UC external-access enforcement may require the location above.

## 5. Bronze — raw ingestion

### 5.1 On-chain (DLT + Auto Loader)
Incrementally discover new Parquet under `s3://aws-public-blockchain/v1.0/btc/` and `/eth/`
and land raw into:
- `bronze.btc_blocks`, `bronze.btc_transactions`
- `bronze.eth_blocks`, `bronze.eth_transactions`

Pattern (per table), via `cloudFiles` with `cloudFiles.region=us-east-2`,
`cloudFiles.format=parquet`, `trigger(availableNow=True)`, dedicated checkpoint, partitioned
by block date. Auto Loader gives backfill + incremental in one model; backfill runs the same
job from history. Schema is captured as-is plus `_ingested_at` and source-path metadata.

> **Prerequisite spike (must pass before building Bronze):** prove `cloudFiles` can **list
> and checkpoint** the public bucket from our workspace. Auto Loader checkpointing gives
> exactly-once file-ingestion semantics, but a public bucket behind a Unity Catalog external
> location can be awkward for file discovery, and the **initial full listing of BTC/ETH
> history is large and can be slow/expensive**. The spike validates: (a) `cloudFiles` listing
> works against the external location; (b) checkpoint persists and resumes; (c) directory
> listing vs. file-notification mode and backfill cost are acceptable. If listing proves
> impractical, fall back to a partitioned `read_files(...)` date-windowed backfill.

### 5.2 Labels (plain connector jobs)
One small job per source, all behind a common connector interface
(`fetch() -> raw_records`), writing `bronze.labels_raw_<source>` with `ingested_at`, source
name, and source version/hash. v1 sources:
- **OFAC SDN** crypto addresses (sanctions).
- **Etherscan public tags** (exchanges, contracts, projects).
- **Chainabuse** (scam/abuse reports).
- **Curated GitHub label repositories** (community label sets).
- **Known-exchange address sets**.

Sources are pluggable so adding lists later is a new connector, not a schema change.

**Source governance (label sources are the weakest input — treat them carefully).** OFAC is
authoritative; Etherscan tags, community GitHub sets, and scraped exchange sets can be stale,
inaccurate, scraped, or **legally questionable**. Each connector record carries:
- `source_license` / `source_terms` — licensing & permitted-use metadata (gate ingestion of
  sources whose terms we can't satisfy).
- `source_fetched_at` + `source_version`/hash — freshness and change tracking.
- `source_confidence` — per-source trust weight feeding label resolution in Gold.
- **Manual-review workflow** — a `silver.labels_review` overlay where analysts can confirm,
  override, or reject ingested labels; manual decisions outrank automated source priority and
  are versioned (who/when/why). This is the bridge to future analyst-curated ground truth.

## 6. Silver — normalization (DLT)

- **`silver.addresses`** — unified cross-chain address dimension.
  - PK: `(chain, address)`. Columns: `address_type`
    (BTC: `p2pkh|p2sh|bech32`; ETH: `eoa|contract|unknown`), `first_seen`, `last_seen`,
    `tx_count`. Derived from exploding BTC tx `inputs`/`outputs` and ETH `from`/`to`.
- **BTC value modelling** — Bitcoin transactions are **many-input/many-output**, so a single
  `(from_address, to_address, value)` edge is not naturally defined. We store **two** tables:
  - **`silver.btc_utxo_movements`** — lossless UTXO-level facts: spent inputs and created
    outputs per tx `(tx_hash, vin/vout index, address, value, spending_tx_hash, block_ts)`.
    This is the source of truth for investigations and clustering.
  - **`silver.transfers`** (BTC rows) — **heuristic allocated** input→output flows derived
    from `btc_utxo_movements` (allocation method recorded in `alloc_method`). Approximate by
    construction; for analytics/graph, not accounting.
- **`silver.transfers`** — normalized value edges (unified across chains):
  `(chain, tx_hash, from_address, to_address, value, asset, block_ts, alloc_method)`. ETH
  rows are exact native-ETH transfers (`alloc_method = exact`); BTC rows are allocated (see
  above). v1 `asset` = native (`BTC`/`ETH`). Substrate for clustering and graph/flow analysis.
- **`silver.address_activity`** — per-address behavioral features (counterparty count,
  in/out volume, activity span, tx frequency) for risk scoring.
- **`silver.labels`** — normalized label facts:
  `(chain, address, category, entity_name, source, confidence, valid_from, valid_to)`.
  Multiple sources may label the same address; conflicts resolved in Gold.

**Data quality**: DLT **expectations** enforce valid per-chain address format, non-null keys,
and value sanity at Bronze→Silver; bad rows are quarantined/dropped per expectation policy.

## 7. Gold — clustering, label resolution, risk (plain Spark jobs)

- **`gold.clusters`** — entity clustering. **Clustering is its own first-class, versioned job
  family**, not a side-effect of label resolution (BTC union-find can grow huge and evolves
  as heuristics improve). Output `(chain, address, cluster_id, cluster_run_id,
  heuristic_version, valid_from, valid_to)` so cluster assignments are reproducible and
  time-travel-able across heuristic revisions; downstream tables reference a `cluster_run_id`.
  - **BTC**: union-find over co-spent inputs (common-input-ownership heuristic); optional
    change-address heuristics as a refinement.
  - **ETH**: lighter — exchange deposit-address grouping (no UTXO co-spend in account model).
- **`gold.address_labels`** — one resolved row per `(chain, address)`:
  - Best `category` + `entity_name` resolved across sources by **priority/confidence**
    (e.g. OFAC > curated > community).
  - Labels **propagated across cluster members**.
  - `risk_score` (rule-based v1): function of category severity (sanctioned/mixer high),
    **N-hop proximity** to known-illicit addresses in the transfer graph, and behavioral
    features. ML propagation deferred.
  - **Explainability (first-class, not optional)** — every scored/labelled row carries:
    - `risk_reasons` — human-readable contributing factors (e.g. "1-hop from OFAC address X").
    - `risk_inputs` — structured inputs/feature values used (for audit/replay).
    - `score_version` — version of the risk-scoring ruleset that produced `risk_score`.
    - `label_resolution_version` — version of the source-priority/conflict-resolution logic.
    These let us defend, audit, and reproduce any verdict — essential for compliance-grade
    intelligence.
- **`gold.address_edges`** — aggregated address/cluster-level edges for downstream
  graph/flow tracing.

## 8. Orchestration & incremental strategy

Two **Databricks Workflows**:
- **Backfill** (one-time): full history through all layers.
- **Daily incremental**: new block dates + refreshed label lists.

Incremental mechanics:
- On-chain: Auto Loader checkpoints (DLT-managed) process only new files.
- Labels: connector jobs `MERGE` into Bronze/Silver (idempotent on source key + version).
- Gold: recompute scores on the **changed address set** for daily runs. Clustering is global,
  so incremental-only assignments drift — daily runs do lightweight incremental cluster updates
  but a **periodic full recompute** publishes a new `cluster_run_id`/`heuristic_version`
  (old runs retained via `valid_from`/`valid_to`). Risk scores carry `score_version`; a ruleset
  change triggers a full re-score, not just a delta.

## 9. Serving & consumers

- **Serving sync**: Delta **Change Data Feed** on `gold.address_labels` → API serving store
  (Postgres or Databricks online table) for low-latency "what is this address?" lookups. CDF
  supports both batch and streaming consumption (`readChangeFeed` / `table_changes()`), so the
  serving sync can run as a scheduled batch now and move to streaming later without redesign.
- **Graph/flow**: `gold.address_edges` + `gold.clusters` feed graph consumers.
- **Analytics**: Databricks SQL over Gold.

## 10. Testing & data quality

- **DLT expectations** for schema/format/null validation at Bronze→Silver.
- **Unit tests** (pure functions on fixtures): address parsers (per chain/type), BTC
  union-find clustering, label resolution, risk-score function.
- **Reconciliation checks** as Workflow tasks: row counts per layer, address-coverage %,
  label-source freshness, cluster-count stability.

## 11. Extensibility notes

- New chains = new Bronze ingestion module + chain-specific address/transfer normalizers
  feeding the same `silver.addresses` / `silver.transfers` contracts. Gold logic is
  chain-aware but generic where possible.
- New label sources = new connector implementing the common interface.
- Deferred upgrades: ETH token-transfer/trace source, ML label propagation, streaming,
  additional chains.

## 12. Open items for implementation planning

- **First task = Auto Loader spike** (§5.1): prove `cloudFiles` listing/checkpoint against the
  public bucket before committing to the Bronze design.
- One catalog vs. three for bronze/silver/gold (workspace convention).
- Concrete serving store choice (Postgres vs. Databricks online table).
- Exact OSINT source endpoints/formats and refresh cadence per source.
- Cluster recompute frequency (full vs. incremental cadence) and compute sizing for backfill.
