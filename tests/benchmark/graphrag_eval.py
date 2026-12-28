#!/usr/bin/env python3
"""Reproducible Multi-Hop GraphRAG vs Flat RAG Accuracy & Latency Benchmark.

Evaluates four deterministic retrieval strategies over a ~330-node interconnected
engineering knowledge graph inside LatticeDB under an identical node and token budget
(`k = 5`, `max_tokens = 600`):

  1. BM25 Lexical Only (`db.fts_search`)
  2. Vector Search Only (`db.vector_search` — offline `hash_embed` or GGUF `bge-small`)
  3. Flat Hybrid (`BM25 + Vector RRF`, no graph traversal or entity resolution)
  4. LatticeDB GraphRAG (`tx.resolve_entity` + `db.retrieve_context` with BM25, HNSW,
     RRF, Forward-Push Personalized PageRank, and point-in-time `AS OF` filtering)

Requires zero third-party pip packages: uses only the Python standard library,
in-repo `bindings/python/src`, and `zig-out/lib/liblattice.{dylib,so,dll}`.
"""

from __future__ import annotations

import argparse
import ctypes
from ctypes import POINTER, byref, c_float, c_size_t, c_uint16, c_uint32, c_void_p
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import platform
import re
import statistics
import sys
import tempfile
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

REPO_ROOT = Path(__file__).resolve().parents[2]
PYTHON_BINDINGS_SRC = REPO_ROOT / "bindings" / "python" / "src"
if str(PYTHON_BINDINGS_SRC) not in sys.path:
    sys.path.insert(0, str(PYTHON_BINDINGS_SRC))


def _configure_default_lib_path() -> None:
    if os.environ.get("LATTICE_LIB_PATH"):
        return
    lib_names = {
        "darwin": "liblattice.dylib",
        "win32": "lattice.dll",
    }
    lib_name = lib_names.get(sys.platform, "liblattice.so")
    candidates = [
        REPO_ROOT / "zig-out" / "lib" / lib_name,
        REPO_ROOT / "zig-out" / "bin" / lib_name,
    ]
    for cand in candidates:
        if cand.exists():
            os.environ["LATTICE_LIB_PATH"] = str(cand)
            return


_configure_default_lib_path()

import latticedb  # noqa: E402
from latticedb._bindings import LatticeNodeId, check_error, get_lib  # noqa: E402

try:
    import numpy as _np  # type: ignore[import-not-found]

    HAS_NUMPY = True
except ImportError:
    _np = None  # type: ignore[assignment]
    HAS_NUMPY = False


# ---------------------------------------------------------------------------
# Zero-dependency stdlib + numpy-compatible FFI vector helpers
# ---------------------------------------------------------------------------


def probe_local_model_cached(model: str, pull: bool = False) -> Optional[Tuple[int, str, str]]:
    """Return `(dimensions, backend, path)` if `model` is cached (or pulled), else `None`."""
    try:
        from latticedb.embedding import native_embed_info

        info = native_embed_info(model, pull=pull)
        return (info.dimensions, info.backend, info.path)
    except Exception:
        return None


def compute_embedding(text: str, mode: str, dims: int) -> List[float]:
    """Compute a float32 vector via `hash_embed` or native GGUF `local_embed` without requiring numpy."""
    if HAS_NUMPY:
        from latticedb import embedding as _emb

        if mode == "hash":
            arr = _emb.hash_embed(text, dimensions=dims)
        else:
            arr = _emb.native_embed(text, model=mode)
        return [float(x) for x in arr.tolist()]

    lib = get_lib()
    encoded = text.encode("utf-8")
    vec_out = POINTER(c_float)()
    dims_out = c_uint32(0)
    if mode == "hash":
        rc = lib._lib.lattice_hash_embed(
            encoded,
            c_size_t(len(encoded)),
            c_uint16(dims),
            byref(vec_out),
            byref(dims_out),
        )
    else:
        model_bytes = mode.encode("utf-8")
        rc = lib._lib.lattice_local_embed(
            encoded,
            c_size_t(len(encoded)),
            model_bytes,
            byref(vec_out),
            byref(dims_out),
        )
    check_error(rc)
    try:
        n = int(dims_out.value)
        return [float(vec_out[i]) for i in range(n)]
    finally:
        lib._lib.lattice_hash_embed_free(vec_out, dims_out)


def set_node_vector(txn: latticedb.Transaction, node_id: int, vec: Sequence[float]) -> None:
    """Attach a global embedding vector to `node_id` (uses `txn.set_vector` when numpy is present)."""
    if HAS_NUMPY:
        arr = _np.asarray(vec, dtype=_np.float32)
        txn.set_vector(node_id, "embedding", arr)
        return

    lib = get_lib()
    n = len(vec)
    c_arr = (c_float * n)(*vec)
    rc = lib._lib.lattice_node_set_vector(
        txn._handle,
        node_id,
        b"embedding",
        c_arr,
        c_uint32(n),
    )
    check_error(rc)


def search_vectors(
    db: latticedb.Database,
    vec: Sequence[float],
    k: int,
    ef_search: int = 64,
) -> List[Tuple[int, float]]:
    """Run HNSW vector search via `db.vector_search` (with stdlib ctypes fallback if numpy is absent)."""
    if HAS_NUMPY:
        arr = _np.asarray(vec, dtype=_np.float32)
        hits = db.vector_search(arr, k=k, ef_search=ef_search)
        return [(h.node_id, h.distance) for h in hits]

    lib = get_lib()
    n = len(vec)
    c_arr = (c_float * n)(*vec)
    res_ptr = c_void_p()
    rc = lib._lib.lattice_vector_search(
        db._handle,
        c_arr,
        c_uint32(n),
        c_uint32(k),
        c_uint16(ef_search),
        byref(res_ptr),
    )
    check_error(rc)
    try:
        count = int(lib._lib.lattice_vector_result_count(res_ptr))
        out: List[Tuple[int, float]] = []
        for i in range(count):
            nid = LatticeNodeId()
            dist = c_float()
            check_error(lib._lib.lattice_vector_result_get(res_ptr, i, byref(nid), byref(dist)))
            out.append((int(nid.value), float(dist.value)))
        return out
    finally:
        if res_ptr.value:
            lib._lib.lattice_vector_result_free(res_ptr)


# ---------------------------------------------------------------------------
# Corpus & Evaluation Data Structures
# ---------------------------------------------------------------------------

STOPWORDS: Set[str] = {
    "a",
    "an",
    "and",
    "are",
    "as",
    "at",
    "be",
    "by",
    "did",
    "does",
    "during",
    "for",
    "from",
    "governs",
    "had",
    "has",
    "in",
    "into",
    "is",
    "it",
    "its",
    "mid",
    "of",
    "on",
    "or",
    "the",
    "that",
    "their",
    "this",
    "to",
    "under",
    "was",
    "were",
    "what",
    "when",
    "where",
    "which",
    "who",
    "whose",
    "with",
}


def tokenize_bm25_or(question: str) -> str:
    """Convert a natural-language question into a fair disjunctive BM25 bag-of-words query."""
    raw_tokens = re.findall(r"[A-Za-z0-9][A-Za-z0-9_-]*", question)
    seen: Set[str] = set()
    kept: List[str] = []
    for tok in raw_tokens:
        low = tok.lower()
        if low in STOPWORDS or len(low) < 2:
            continue
        # Strip hyphens for safe FTS token syntax (in Lattice FTS `-word` is exclusion)
        for sub in tok.split("-"):
            sub_low = sub.lower()
            if len(sub_low) >= 2 and sub_low not in STOPWORDS and sub_low not in seen:
                seen.add(sub_low)
                kept.append(sub)
    return " OR ".join(kept) if kept else "engineering"


def extract_entity_candidates(question: str) -> List[str]:
    """Extract capitalized / technical tokens from a question for `tx.resolve_entity` lookup."""
    tokens = re.findall(r"\b[A-Z][A-Za-z0-9*-]{1,24}\b", question)
    skip = {"Which", "What", "Who", "When", "Where", "Whose", "How", "During", "Under"}
    out: List[str] = []
    seen: Set[str] = set()
    for t in tokens:
        if t not in skip and t not in seen:
            seen.add(t)
            out.append(t)
    return out


@dataclass(frozen=True)
class EvalQuestion:
    qid: str
    category: str
    question: str
    gold_doc_ids: Tuple[str, ...]
    as_of_ms: Optional[int] = None


@dataclass
class CorpusManifest:
    note_id_by_doc_id: Dict[str, int] = field(default_factory=dict)
    doc_id_by_node_id: Dict[int, str] = field(default_factory=dict)
    token_cost_by_node_id: Dict[int, int] = field(default_factory=dict)
    valid_window_by_node_id: Dict[int, Tuple[Optional[int], Optional[int]]] = field(
        default_factory=dict
    )
    total_nodes: int = 0
    total_notes: int = 0
    total_entities: int = 0
    total_edges: int = 0
    entity_matches_verified: int = 0
    questions: List[EvalQuestion] = field(default_factory=list)


def _estimate_node_tokens(props: Dict[str, Any]) -> int:
    """Match LatticeDB `retrieve_context`'s ~4-chars-per-token node prompt budget."""
    summary_chars = 44 + sum(len(f"{k}={v}; ") for k, v in props.items() if v is not None)
    return max(1, (summary_chars + 3) // 4)


# ---------------------------------------------------------------------------
# Deterministic Multi-Hop & Evolving Engineering Corpus Builder (~332 nodes)
# ---------------------------------------------------------------------------

EPOCH_2024_START = 1_704_067_200_000  # 2024-01-01T00:00:00Z
EPOCH_2025_START = 1_735_689_600_000  # 2025-01-01T00:00:00Z
EPOCH_2026_START = 1_767_225_600_000  # 2026-01-01T00:00:00Z
QUERY_AS_OF_2025 = 1_750_000_000_000  # 2025-06-15T14:13:20Z


def build_corpus(
    db: latticedb.Database,
    embed_mode: str,
    vector_dims: int,
) -> CorpusManifest:
    """Populate `db` with a realistic ~332-node engineering knowledge graph & 48 multi-hop queries."""
    manifest = CorpusManifest()
    db.create_node_fts_index("Note", "body")
    db.create_node_property_index("Note", "doc_id")
    db.create_node_property_index("System", "name")

    pending_notes: List[Dict[str, Any]] = []
    pending_edges_by_doc: List[Tuple[str, str, str]] = []
    entity_links: List[Tuple[str, str]] = []  # (doc_id, surface_mention)

    def add_note(
        doc_id: str,
        title: str,
        body: str,
        category: str,
        valid_from: Optional[int] = None,
        valid_to: Optional[int] = None,
    ) -> None:
        props: Dict[str, Any] = {
            "doc_id": doc_id,
            "title": title,
            "body": body,
            "category": category,
        }
        if valid_from is not None:
            props["valid_from"] = valid_from
        if valid_to is not None:
            props["valid_to"] = valid_to
        pending_notes.append({"labels": ["Note"], "properties": props})

    # ------------------------------------------------------------------
    # Category 1: 12 Two-Hop Causal Incident Chains (3 gold hops each)
    # Note A (Outage -> Service) -> Note B (Service -> Team) -> Note C (Team -> Lead)
    # Note B and Note C share zero lexical or semantic overlap with the outage symptom!
    # ------------------------------------------------------------------
    causal_chains = [
        (
            "01",
            "billing double-charge outage",
            "Duplicate invoice charges hit enterprise checkout sessions during regional burst",
            "ledger-reconciler",
            "Squad Meridian",
            "Priya Nair",
            "@pnair",
        ),
        (
            "02",
            "webhook delivery blackout",
            "Outbound partner webhook callbacks stalled for forty-two minutes across webhooks",
            "hook-dispatcher",
            "Squad Horizon",
            "Marcus Vance",
            "@mvance",
        ),
        (
            "03",
            "SSO token refresh outage",
            "Enterprise SAML login refresh loops rejected browser sessions at edge login",
            "oidc-mint-worker",
            "Squad Bastion",
            "Elena Rostova",
            "@erostova",
        ),
        (
            "04",
            "search autocomplete spike",
            "Typeahead prefix queries exceeded four-second tail latency on storefront",
            "trie-ranker-svc",
            "Squad Quartz",
            "Kenji Takahashi",
            "@ktakahashi",
        ),
        (
            "05",
            "PDF invoice export stall",
            "Monthly statement PDF rendering queues backed up past eighty thousand jobs",
            "doc-compositor",
            "Squad Papyrus",
            "Hannah Lindqvist",
            "@hlindqvist",
        ),
        (
            "06",
            "push notification storm",
            "Mobile device push alerts fired triplicate badge updates on iOS handsets",
            "apns-relay-daemon",
            "Squad Beacon",
            "Mateo Alvarez",
            "@malvarez",
        ),
        (
            "07",
            "realtime analytics lag",
            "Merchant revenue dashboard tiles froze ninety minutes behind live ingestion",
            "rollup-aggregator",
            "Squad Prism",
            "Nadia Okafor",
            "@nokafor",
        ),
        (
            "08",
            "cart promo discount failure",
            "Seasonal coupon codes threw HTTP 502 errors during flash promotional checkout",
            "voucher-eval-engine",
            "Squad Cascade",
            "Liam O'Connor",
            "@loconnor",
        ),
        (
            "09",
            "audit log archival gap",
            "Immutable security trail exports missed twelve compliance partition batches",
            "journal-shipper",
            "Squad Sentinel",
            "Mei-Ling Zhou",
            "@mzhou",
        ),
        (
            "10",
            "media thumbnail corruption",
            "Uploaded product gallery previews rendered zero-byte WebP artifacts on CDN",
            "img-transcoder",
            "Squad Canvas",
            "Devon Brooks",
            "@dbrooks",
        ),
        (
            "11",
            "tax jurisdiction miscalculation",
            "Cross-border VAT totals reverted to zero-rate fallback on EU orders",
            "tariff-resolver",
            "Squad Compass",
            "Sofia Rossi",
            "@srossi",
        ),
        (
            "12",
            "sandbox API key revocation delay",
            "Rotated developer tokens remained accepted at gateway for nineteen minutes",
            "key-propagator",
            "Squad Keystone",
            "Tariq Haddad",
            "@thaddad",
        ),
    ]

    for cid, symptom, detail, service, squad, lead, handle in causal_chains:
        inc_id = f"INC-{cid}"
        svc_id = f"SVC-{cid}"
        org_id = f"ORG-{cid}"
        add_note(
            inc_id,
            f"Incident {inc_id}: {symptom}",
            f"Postmortem for {symptom}: {detail}; root trigger traced to unbounded retry loop inside {service}.",
            "causal_2hop",
        )
        add_note(
            svc_id,
            f"Service Catalog: {service}",
            f"Microservice {service} runs in tier-1 production and is maintained by {squad}.",
            "causal_2hop",
        )
        add_note(
            org_id,
            f"Engineering Roster: {squad}",
            f"{lead} ({handle}) is staff principal engineering lead and escalation owner for {squad}.",
            "causal_2hop",
        )
        pending_edges_by_doc.append((inc_id, svc_id, "CAUSED_BY"))
        pending_edges_by_doc.append((svc_id, org_id, "OWNED_BY"))

        # Add 3 realistic partial-overlap distractors per incident (36 distractors)
        symptom_head = symptom.split()[0]
        for d_idx, angle in enumerate(
            [
                f"Customer support status template for {symptom_head} incidents affecting external users",
                f"Quarterly SLA credit review covering historical {symptom_head} outage tickets",
                f"PagerDuty alert routing runbook for {symptom_head} escalation triage",
            ],
            start=1,
        ):
            dist_id = f"DIST-INC-{cid}-{d_idx}"
            next_dist = f"DIST-INC-{cid}-{((d_idx) % 3) + 1}"
            add_note(
                dist_id,
                f"Comms Log {dist_id}",
                f"{angle}; escalation routed to general incident commander bridge.",
                "distractor",
            )
            pending_edges_by_doc.append((dist_id, next_dist, "RELATED_COMMS"))

        manifest.questions.append(
            EvalQuestion(
                qid=f"Q-CAUSAL-{cid}",
                category="2-Hop Causal Chains",
                question=f"Which principal engineering lead owns the service that triggered the {symptom}?",
                gold_doc_ids=(inc_id, svc_id, org_id),
            )
        )

    # ------------------------------------------------------------------
    # Category 2: 12 Three-Hop Dependency & Governance Chains (3 gold hops each)
    # Workflow Note -> Worker Note -> Datastore Compliance Policy Note
    # ------------------------------------------------------------------
    dep_chains = [
        (
            "01",
            "checkout-settlement workflow",
            "Executes end-of-day card capture batching for merchant payouts",
            "clearing-batch-worker",
            "vault-shard-alpha",
            "POL-PCI-77: Mandatory hardware HSM envelope encryption and 7-year WORM retention",
        ),
        (
            "02",
            "kyc-identity-verification flow",
            "Validates government passport uploads during merchant onboarding",
            "biometric-ocr-worker",
            "enclave-store-biometric",
            "POL-GDPR-19: Strict 30-day automatic PII erasure and EU-central residency lock",
        ),
        (
            "03",
            "telehealth-prescription pipeline",
            "Routes signed clinical e-prescriptions to partner pharmacy networks",
            "hl7-bridge-daemon",
            "clinical-archive-db",
            "POL-HIPAA-42: Dual-custodian break-glass audit logging on every schema migration",
        ),
        (
            "04",
            "wire-aml-screening pipeline",
            "Scores cross-border SWIFT transfers against sanctions watchlists",
            "sanctions-graph-scorer",
            "fincen-ledger-cluster",
            "POL-SOX-08: Change-advisory freeze during quarterly close and 5-year immutable journal",
        ),
        (
            "05",
            "payroll-ach-origination flow",
            "Generates NACHA direct-deposit files for enterprise payroll runs",
            "nacha-formatter-svc",
            "treasury-ach-vault",
            "POL-SOC2-61: Hardware FIDO2 quorum approval required before DDL or index rebuilds",
        ),
        (
            "06",
            "chargeback-dispute-evidence flow",
            "Bundles cardholder receipt transcripts for issuing-bank arbitration",
            "arbitration-packager",
            "dispute-blob-store",
            "POL-CARD-33: Automatic PAN tokenization and 18-month chargeback retention window",
        ),
        (
            "07",
            "usage-metering-billing pipeline",
            "Aggregates per-second API token consumption into monthly invoices",
            "meter-window-flusher",
            "chronicle-ts-cluster",
            "POL-REV-14: Revenue-recognition immutability seal after UTC month-end close",
        ),
        (
            "08",
            "device-attestation-login flow",
            "Verifies hardware TPM quotes for corporate zero-trust laptops",
            "tpm-quote-verifier",
            "trust-anchor-registry",
            "POL-FEDRAMP-90: FIPS 140-3 validated TLS ciphers and continuous air-gap backup",
        ),
        (
            "09",
            "clinical-trial-consent workflow",
            "Records patient e-signature versions across multi-site study cohorts",
            "ecrf-sync-engine",
            "trial-protocol-store",
            "POL-FDA21-11: Cryptographic timestamp countersignature on every record amendment",
        ),
        (
            "10",
            "insider-trading-surveillance flow",
            "Correlates employee brokerage executions against restricted symbol lists",
            "trade-blotter-matcher",
            "sec17a4-worm-store",
            "POL-FINRA-55: Non-rewritable WORM object lock with designated third-party escrow",
        ),
        (
            "11",
            "autonomous-fleet-telemetry pipeline",
            "Streams roadside lidar disengagement frames for safety review",
            "sensor-bag-ingestor",
            "homologation-lake",
            "POL-ISO26262-04: Full lineage checksum verification before raw frame compaction",
        ),
        (
            "12",
            "sovereign-cloud-key-escrow flow",
            "Synchronizes tenant BYOK wrapping keys into regional HSM partitions",
            "kms-envelope-agent",
            "dora-keystore-ring",
            "POL-DORA-28: Split-knowledge shamir ceremony required for cross-region restore",
        ),
    ]

    for did, workflow, wf_desc, worker, datastore, policy in dep_chains:
        wf_id = f"WF-{did}"
        wk_id = f"WK-{did}"
        pol_id = f"POL-{did}"
        add_note(
            wf_id,
            f"Workflow Spec: {workflow}",
            f"Architecture specification for {workflow}: {wf_desc}; delegates asynchronous execution to {worker}.",
            "dep_3hop",
        )
        add_note(
            wk_id,
            f"Runtime Topology: {worker}",
            f"Daemon {worker} reads and commits durable state inside {datastore}.",
            "dep_3hop",
        )
        add_note(
            pol_id,
            f"Governance Rule for {datastore}",
            f"Datastore {datastore} is bound by compliance mandate {policy}.",
            "dep_3hop",
        )
        pending_edges_by_doc.append((wf_id, wk_id, "DELEGATES_TO"))
        pending_edges_by_doc.append((wk_id, pol_id, "GOVERNED_BY"))

        wf_head = workflow.split("-")[0]
        for d_idx in range(1, 4):
            dist_id = f"DIST-WF-{did}-{d_idx}"
            next_dist = f"DIST-WF-{did}-{(d_idx % 3) + 1}"
            add_note(
                dist_id,
                f"Product PRD {dist_id}: {wf_head}",
                f"Quarterly roadmap KPIs and latency SLO targets for {wf_head} compliance governance phase {d_idx}.",
                "distractor",
            )
            pending_edges_by_doc.append((dist_id, next_dist, "ROADMAP_LINK"))

        manifest.questions.append(
            EvalQuestion(
                qid=f"Q-DEP-{did}",
                category="3-Hop Dependency & Governance",
                question=f"What compliance governance mandate applies to the datastore backing the {workflow}?",
                gold_doc_ids=(wf_id, wk_id, pol_id),
            )
        )

    # ------------------------------------------------------------------
    # Category 3: 12 Entity Alias & Typo Resolution Scenarios (`resolve_entity`)
    # Canonical System entity seeded with alias; Note 1 uses alias, Note 2 uses typo!
    # ------------------------------------------------------------------
    entity_scenarios = [
        (
            "01",
            "PostgreSQL",
            ["PG-16", "Postgres"],
            "PG-16",
            "PosgreSQL",
            "tuple lock contention spiked transaction wait queues above ninety seconds",
            "set idle_in_transaction_session_timeout=15000ms and max_locks_per_transaction=256",
            "lock contention wait queues",
        ),
        (
            "02",
            "Kubernetes",
            ["K8s", "Kube"],
            "K8s",
            "Kubernets",
            "ingress pod SYN packet drops reached fourteen percent during node scale-up",
            "raise sysctl net.netfilter.nf_conntrack_max=524288 on daemonset init containers",
            "SYN packet drops",
        ),
        (
            "03",
            "ClickHouse",
            ["CH-Analytics"],
            "CH-Analytics",
            "ClikHouse",
            "TooManyParts exception halted background MergeTree partition ingestion",
            "configure parts_to_throw_insert=600 and background_pool_size=32 in server profile",
            "TooManyParts ingestion halt",
        ),
        (
            "04",
            "Elasticsearch",
            ["ES-Search"],
            "ES-Search",
            "Elastcsearch",
            "circuit_breaking_exception aborted parent JVM heap allocations during aggregations",
            "enable doc_values on high-cardinality keyword fields and cap indices.breaker.total.limit=70%",
            "JVM circuit breaker abort",
        ),
        (
            "05",
            "Cassandra",
            ["C*-Ring"],
            "C*-Ring",
            "Casandra",
            "tombstone_failure_threshold aborted range scans across partitioned wide rows",
            "reduce gc_grace_seconds=86400 and switch table compaction to TimeWindowCompactionStrategy",
            "tombstone scan failure",
        ),
        (
            "06",
            "EnvoyProxy",
            ["Edge-Envoy"],
            "Edge-Envoy",
            "EnvyProxy",
            "upstream_reset_before_response_started surged 503 errors under HTTP/2 keepalive",
            "align common_http_protocol_options.idle_timeout=55s below upstream ALB 60s timeout",
            "HTTP/2 503 upstream reset",
        ),
        (
            "07",
            "Prometheus",
            ["Prom-TSDB"],
            "Prom-TSDB",
            "Promethus",
            "WAL replay OOM-killed collector statefulset after pod eviction restart",
            "drop unbounded PodUID label via metric_relabel_configs and enable storage.tsdb.wal-compression",
            "WAL replay OOM crash",
        ),
        (
            "08",
            "CockroachDB",
            ["CRDB"],
            "CRDB",
            "CockrochDB",
            "WriteTooOldError retries cascaded across contended leaseholder ranges",
            "partition hot index by hash sharding using Buckets=16 and enable closed_timestamp follower reads",
            "WriteTooOldError leaseholder contention",
        ),
        (
            "09",
            "RabbitMQ",
            ["RMQ-Broker"],
            "RMQ-Broker",
            "RabitMQ",
            "publisher flow-control blocked TCP sockets when classic mirrored queues paged to disk",
            "migrate workloads to Quorum Queues with delivery_limit=10 and consumer prefetch_count=64",
            "publisher flow-control socket block",
        ),
        (
            "10",
            "Memcached",
            ["Memcache-Pool"],
            "Memcache-Pool",
            "Memcahed",
            "slab calcification starved 4KB item class evicting hot session keys prematurely",
            "enable modern slab_reassign and slab_automove=1 withlru_crawler",
            "slab calcification eviction",
        ),
        (
            "11",
            "OpenTelemetry",
            ["OTel-Collector"],
            "OTel-Collector",
            "OpenTelemtry",
            "exporter queue full dropped thirty-eight percent of distributed trace spans",
            "insert memory_limiter processor ahead of batch processor with send_batch_max_size=2048",
            "dropped trace spans",
        ),
        (
            "12",
            "ZooKeeper",
            ["ZK-Quorum"],
            "ZK-Quorum",
            "ZooKeper",
            "fsync warning pauses above four seconds triggered leader election flapping",
            "isolate transaction dataLogDir onto dedicated NVMe volume and set preAllocSize=65536",
            "leader election flapping",
        ),
    ]

    for eid, canonical, aliases, alias_mention, typo_mention, symptom_txt, fix_txt, q_topic in entity_scenarios:
        inc_doc = f"ENT-INC-{eid}"
        fix_doc = f"ENT-RUN-{eid}"
        add_note(
            inc_doc,
            f"Field Report {inc_doc} ({alias_mention})",
            f"Production alert on {alias_mention}: {symptom_txt}.",
            "entity_resolution",
        )
        add_note(
            fix_doc,
            f"Tuning Guide {fix_doc} ({typo_mention})",
            f"Verified remediation for {typo_mention}: {fix_txt}.",
            "entity_resolution",
        )
        entity_links.append((inc_doc, alias_mention))
        entity_links.append((fix_doc, typo_mention))

        # Distractors explicitly mentioning the CANONICAL name on unrelated topics (36 distractors)
        for d_idx, topic in enumerate(
            [
                f"Standard Helm chart upgrade checklist and container image tags for {canonical}",
                f"Annual license inventory and cloud instance cost forecast for {canonical} clusters",
                f"Onboarding tutorial and local Docker Compose quickstart for {canonical} developers",
            ],
            start=1,
        ):
            dist_id = f"DIST-ENT-{eid}-{d_idx}"
            next_dist = f"DIST-ENT-{eid}-{(d_idx % 3) + 1}"
            add_note(
                dist_id,
                f"General Wiki {dist_id}: {canonical}",
                f"{topic}; see platform portal for {canonical} trouble tickets.",
                "distractor",
            )
            pending_edges_by_doc.append((dist_id, next_dist, "WIKI_SEE_ALSO"))

        manifest.questions.append(
            EvalQuestion(
                qid=f"Q-ENT-{eid}",
                category="Entity Alias & Typo Resolution",
                question=f"What verified tuning remediation resolves {q_topic} on {canonical}?",
                gold_doc_ids=(inc_doc, fix_doc),
            )
        )

    # ------------------------------------------------------------------
    # Category 4: 12 Temporal Supersession (`AS OF`) Point-in-Time Scenarios
    # 3 validity epochs (2024, 2025, 2026) + current distractors; queries ask AS OF mid-2025!
    # ------------------------------------------------------------------
    temporal_scenarios = [
        (
            "01",
            "checkout-api rate limit policy",
            ("1,200 req/min token bucket", "ADR-2401: Conservative launch limit on legacy NGINX"),
            ("4,500 req/min sliding window", "ADR-2501: Raised after Envoy global quota cache rollout"),
            ("12,000 req/min adaptive concurrency", "ADR-2601: Dynamic AIMD shedding on Rust edge"),
        ),
        (
            "02",
            "payments-db primary failover region",
            ("us-east-1a synchronous standby", "ADR-2402: Single-region multi-AZ RDS topology"),
            ("us-west-2 active-passive Patroni", "ADR-2502: Cross-region WAL shipping under 400ms RPO"),
            ("eu-central-1 multi-active Raft", "ADR-2602: Geo-partitioned active-active consensus"),
        ),
        (
            "03",
            "merchant-webhook signing algorithm",
            ("HMAC-SHA1 legacy header", "ADR-2403: Retained for v1 partner SDK compatibility"),
            ("HMAC-SHA256 timestamped v2", "ADR-2503: Enforced 5-minute replay nonce window"),
            ("Ed25519 asymmetric detached JWS", "ADR-2603: Zero-shared-secret public key verification"),
        ),
        (
            "04",
            "session-cookie TTL configuration",
            ("30-day persistent cookie", "ADR-2404: Consumer growth default prior to SOC2 audit"),
            ("12-hour idle / 7-day absolute TTL", "ADR-2504: Mandated by enterprise SOC2 Type II control"),
            ("15-minute short-lived DPoP access token", "ADR-2604: Sender-constrained token binding"),
        ),
        (
            "05",
            "fraud-model feature store backend",
            ("nightly Parquet S3 batch snapshot", "ADR-2405: 24-hour staleness acceptable for v1 rules"),
            ("Redis Cluster online hash tables", "ADR-2505: Sub-5ms point lookups for streaming features"),
            ("LatticeDB embedded HNSW + graph store", "ADR-2605: Co-located multi-hop ring-fraud features"),
        ),
        (
            "06",
            "log-ingestion retention tiering",
            ("90-day hot CloudWatch logs", "ADR-2406: Default managed logging at seed stage"),
            ("14-day hot NVMe + 365-day Zstd S3", "ADR-2506: Cut observability spend 62% during scale-up"),
            ("7-day hot ClickHouse + Iceberg cold lake", "ADR-2606: Unified columnar SQL query tier"),
        ),
        (
            "07",
            "CI artifact container base image",
            ("ubuntu:22.04 full runtime", "ADR-2407: Rapid developer debugging convenience"),
            ("debian-bookworm-slim nonroot", "ADR-2507: Eliminated 84 high-severity CVE packages"),
            ("distroless static scratch image", "ADR-2607: Zero shell binary surface for FedRAMP"),
        ),
        (
            "08",
            "search-index embedding dimensionality",
            ("1536-d remote OpenAI Ada vectors", "ADR-2408: Initial cloud API prototype"),
            ("384-d local BGE-Small GGUF vectors", "ADR-2508: Removed external network dependency & cut RAM 4x"),
            ("256-d Matryoshka SQ8 quantized vectors", "ADR-2608: Fitted 10M vectors inside 3GB edge footprint"),
        ),
        (
            "09",
            "internal RPC serialization protocol",
            ("JSON-over-HTTP/1.1 REST payloads", "ADR-2409: Human-readable service bootstrapping"),
            ("Protobuf gRPC over HTTP/2 mTLS", "ADR-2509: Strict schema contracts and streaming multiplex"),
            ("Cap'n Proto zero-copy shared memory", "ADR-2609: Sub-microsecond sidecar IPC"),
        ),
        (
            "10",
            "database backup verification schedule",
            ("weekly manual restore spot-check", "ADR-2410: Early ops runbook"),
            ("every-6-hour automated checksum restore", "ADR-2510: Continuous recovery drill pipeline"),
            ("continuous streaming WAL shadow replica", "ADR-2610: Instant zero-RPO point-in-time validation"),
        ),
        (
            "11",
            "GPU inference batching scheduler",
            ("static batch_size=8 FIFO queue", "ADR-2411: Fixed latency predictability for early traffic"),
            ("continuous paged-attention dynamic batching", "ADR-2511: Tripled token throughput under burst load"),
            ("disaggregated prefill-decode KV routing", "ADR-2611: Isolated TTFT from long-context decode"),
        ),
        (
            "12",
            "customer PII encryption key rotation",
            ("annual manual master-key rotation", "ADR-2412: Initial compliance baseline"),
            ("90-day automated KMS envelope rotation", "ADR-2512: Per-tenant DEK re-wrapping job"),
            ("24-hour ephemeral enclave session keys", "ADR-2612: Hardware nitro attestation key lifecycle"),
        ),
    ]

    for tid, subject, v24, v25, v26 in temporal_scenarios:
        epochs = [
            ("2024", v24[0], v24[1], EPOCH_2024_START, EPOCH_2025_START),
            ("2025", v25[0], v25[1], EPOCH_2025_START, EPOCH_2026_START),
            ("2026", v26[0], v26[1], EPOCH_2026_START, None),
        ]
        for yr, setting, adr_text, vf, vt in epochs:
            cfg_doc = f"TMP-CFG-{tid}-{yr}"
            adr_doc = f"TMP-ADR-{tid}-{yr}"
            add_note(
                cfg_doc,
                f"Config Record ({yr}): {subject}",
                f"Active production specification for {subject}: {setting}.",
                "temporal_as_of",
                valid_from=vf,
                valid_to=vt,
            )
            add_note(
                adr_doc,
                f"Architecture Decision ({yr})",
                f"{adr_text} (governs deployment of {setting}).",
                "temporal_as_of",
                valid_from=vf,
                valid_to=vt,
            )
            pending_edges_by_doc.append((cfg_doc, adr_doc, "JUSTIFIED_BY"))

        # Add 2 current 2026 operational notes repeating the exact subject keywords (24 distractors)
        for d_idx in range(1, 3):
            dist_id = f"DIST-TMP-{tid}-{d_idx}"
            add_note(
                dist_id,
                f"2026 Ops Memo {dist_id}: {subject}",
                f"Current 2026 operational checklist and monitoring dashboard for {subject} rollout.",
                "distractor",
                valid_from=EPOCH_2026_START,
                valid_to=None,
            )
        pending_edges_by_doc.append((f"DIST-TMP-{tid}-1", f"DIST-TMP-{tid}-2", "OPS_FOLLOWUP"))

        manifest.questions.append(
            EvalQuestion(
                qid=f"Q-TMP-{tid}",
                category="Temporal Supersession (AS OF)",
                question=f"What was the active {subject} and its architecture decision rationale as of June 2025?",
                gold_doc_ids=(f"TMP-CFG-{tid}-2025", f"TMP-ADR-{tid}-2025"),
                as_of_ms=QUERY_AS_OF_2025,
            )
        )

    # ------------------------------------------------------------------
    # Materialize all entities, notes, embeddings, and relationships in ACID batch txns
    # ------------------------------------------------------------------
    with db.write() as txn:
        # 1. Seed canonical `:System` entities and their known abbreviations
        for _eid, canonical, aliases, *_rest in entity_scenarios:
            res = txn.resolve_entity("System", canonical)
            txn.set_property(res.node_id, "aliases", list(aliases))
            manifest.total_entities += 1

        # 2. Batch insert all `:Note` documents in one FFI call
        note_ids = txn.batch_insert_nodes(pending_notes)
        manifest.total_notes = len(note_ids)
        for spec, nid in zip(pending_notes, note_ids):
            props = spec["properties"]
            doc_id = str(props["doc_id"])
            manifest.note_id_by_doc_id[doc_id] = nid
            manifest.doc_id_by_node_id[nid] = doc_id
            manifest.token_cost_by_node_id[nid] = _estimate_node_tokens(props)
            manifest.valid_window_by_node_id[nid] = (
                props.get("valid_from"),
                props.get("valid_to"),
            )
            text_for_vec = f"{props['title']}. {props['body']}"
            vec = compute_embedding(text_for_vec, embed_mode, vector_dims)
            set_node_vector(txn, nid, vec)

        # 3. Resolve fragmented surface mentions & typos via `txn.resolve_entity`
        edge_specs: List[Dict[str, Any]] = []
        for src_doc, dst_doc, etype in pending_edges_by_doc:
            edge_specs.append(
                {
                    "source": manifest.note_id_by_doc_id[src_doc],
                    "target": manifest.note_id_by_doc_id[dst_doc],
                    "edge_type": etype,
                }
            )

        for doc_id, surface_mention in entity_links:
            resolved = txn.resolve_entity(
                "System",
                surface_mention,
                max_edit_distance=2,
                create_if_missing=False,
                record_alias=True,
            )
            assert resolved.found, f"resolve_entity failed to link {surface_mention!r}"
            manifest.entity_matches_verified += 1
            edge_specs.append(
                {
                    "source": manifest.note_id_by_doc_id[doc_id],
                    "target": resolved.node_id,
                    "edge_type": "MENTIONS_SYSTEM",
                }
            )

        edge_ids = txn.batch_insert_edges(edge_specs)
        manifest.total_edges = len(edge_ids)
        manifest.total_nodes = manifest.total_notes + manifest.total_entities
        txn.commit()

    return manifest


# ---------------------------------------------------------------------------
# Four Deterministic Retrieval Strategies (Identical k & max_tokens Budget)
# ---------------------------------------------------------------------------


def _apply_budget(
    candidate_ids: Sequence[int],
    manifest: CorpusManifest,
    k: int,
    max_tokens: int,
) -> Tuple[List[int], int]:
    """Select up to `k` unique nodes fitting inside `max_tokens`."""
    selected: List[int] = []
    seen: Set[int] = set()
    used_tokens = 24  # header budget matching `retrieve_context`'s 96-char header reserve
    for nid in candidate_ids:
        if nid in seen:
            continue
        seen.add(nid)
        if len(selected) >= k:
            break
        cost = manifest.token_cost_by_node_id.get(nid, 24)
        if selected and (used_tokens + cost) > max_tokens:
            break
        selected.append(nid)
        used_tokens += cost
    return selected, used_tokens


def _passes_temporal(
    nid: int,
    as_of_ms: Optional[int],
    manifest: CorpusManifest,
) -> bool:
    if as_of_ms is None:
        return True
    vf, vt = manifest.valid_window_by_node_id.get(nid, (None, None))
    if vf is not None and vf > as_of_ms:
        return False
    if vt is not None and vt <= as_of_ms:
        return False
    return True


def retrieve_bm25_only(
    db: latticedb.Database,
    q: EvalQuestion,
    manifest: CorpusManifest,
    k: int,
    max_tokens: int,
) -> Tuple[List[int], int]:
    bm25_q = tokenize_bm25_or(q.question)
    hits = db.fts_search("Note", "body", bm25_q, limit=max(20, k * 4))
    return _apply_budget([h.node_id for h in hits], manifest, k, max_tokens)


def retrieve_vector_only(
    db: latticedb.Database,
    q: EvalQuestion,
    manifest: CorpusManifest,
    embed_mode: str,
    vector_dims: int,
    k: int,
    max_tokens: int,
) -> Tuple[List[int], int]:
    qvec = compute_embedding(q.question, embed_mode, vector_dims)
    hits = search_vectors(db, qvec, k=max(20, k * 4), ef_search=64)
    return _apply_budget([nid for nid, _dist in hits], manifest, k, max_tokens)


def retrieve_flat_hybrid_rrf(
    db: latticedb.Database,
    q: EvalQuestion,
    manifest: CorpusManifest,
    embed_mode: str,
    vector_dims: int,
    k: int,
    max_tokens: int,
) -> Tuple[List[int], int]:
    bm25_q = tokenize_bm25_or(q.question)
    pool = max(20, k * 4)
    fts_hits = db.fts_search("Note", "body", bm25_q, limit=pool)
    qvec = compute_embedding(q.question, embed_mode, vector_dims)
    vec_hits = search_vectors(db, qvec, k=pool, ef_search=64)

    rrf_scores: Dict[int, float] = {}
    for rank, h in enumerate(fts_hits):
        rrf_scores[h.node_id] = rrf_scores.get(h.node_id, 0.0) + 1.0 / (60.0 + rank + 1.0)
    for rank, (nid, _dist) in enumerate(vec_hits):
        rrf_scores[nid] = rrf_scores.get(nid, 0.0) + 1.0 / (60.0 + rank + 1.0)

    ranked = [
        nid
        for nid, _score in sorted(rrf_scores.items(), key=lambda kv: (-kv[1], kv[0]))
    ]
    return _apply_budget(ranked, manifest, k, max_tokens)


def retrieve_latticedb_graphrag(
    db: latticedb.Database,
    q: EvalQuestion,
    manifest: CorpusManifest,
    embed_mode: str,
    vector_dims: int,
    k: int,
    max_tokens: int,
) -> Tuple[List[int], int]:
    bm25_q = tokenize_bm25_or(q.question)

    # 1. Resolve canonical entity mentions (exact / alias / single-edit fuzzy on >=5-char names)
    seeds: List[int] = []
    candidates = extract_entity_candidates(q.question)
    if candidates:
        with db.read() as txn:
            for cand in candidates:
                edit_budget = 1 if len(cand) >= 5 else 0
                res = txn.resolve_entity(
                    "System",
                    cand,
                    max_edit_distance=edit_budget,
                    create_if_missing=False,
                    record_alias=False,
                )
                if res.found and res.node_id not in seeds:
                    seeds.append(res.node_id)

    # 2. Seed top high-precision lexical + vector RRF anchor (filtered by `as_of_ms`)
    # so Personalized PageRank concentrates random-walk mass on the primary entry hop.
    fts_hits = db.fts_search("Note", "body", bm25_q, limit=12)
    qvec = compute_embedding(q.question, embed_mode, vector_dims)
    vec_hits = search_vectors(db, qvec, k=12, ef_search=64)
    anchor_rrf: Dict[int, float] = {}
    for rank, h in enumerate(fts_hits):
        if _passes_temporal(h.node_id, q.as_of_ms, manifest):
            anchor_rrf[h.node_id] = anchor_rrf.get(h.node_id, 0.0) + 1.0 / (10.0 + rank + 1.0)
    for rank, (nid, _dist) in enumerate(vec_hits):
        if _passes_temporal(nid, q.as_of_ms, manifest):
            anchor_rrf[nid] = anchor_rrf.get(nid, 0.0) + 0.6 / (10.0 + rank + 1.0)

    if anchor_rrf and not seeds:
        top_anchor = max(anchor_rrf.items(), key=lambda kv: (kv[1], -kv[0]))[0]
        seeds.append(top_anchor)

    # 3. Single-call LatticeDB `retrieve_context`: BM25 + HNSW + RRF + Local PPR + AS OF
    ctx = db.retrieve_context(
        query=bm25_q if not seeds else None,
        seeds=seeds if seeds else None,
        fts_label="Note",
        fts_property="body",
        use_hash_embed=(embed_mode == "hash" and not seeds),
        use_local_embed=(embed_mode != "hash" and not seeds),
        embed_model=(None if embed_mode == "hash" else embed_mode),
        damping=0.85,
        epsilon=1e-4,
        max_hops=3,
        max_nodes=k,
        max_tokens=max_tokens,
        penalize_hubs=True,
        as_of_ms=q.as_of_ms,
    )
    return [n.id for n in ctx.nodes], ctx.estimated_tokens


# ---------------------------------------------------------------------------
# Evaluation Harness & Markdown Report Generator
# ---------------------------------------------------------------------------


@dataclass
class StrategyReport:
    name: str
    evidence_recall_pct: float
    complete_answerability_pct: float
    mean_tokens: float
    p50_ms: float
    p95_ms: float
    by_category: Dict[str, Tuple[float, float]]  # category -> (recall_pct, complete_pct)


def _percentile(sorted_vals: Sequence[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return sorted_vals[idx]


def evaluate_mode(
    embed_mode: str,
    k: int,
    max_tokens: int,
    runs: int,
) -> Tuple[CorpusManifest, int, List[StrategyReport]]:
    if embed_mode == "hash":
        vector_dims = 128
    else:
        info = probe_local_model_cached(embed_mode, pull=False)
        vector_dims = info[0] if info is not None else 384

    with tempfile.TemporaryDirectory(prefix="lattice_graphrag_eval_") as tmpdir:
        db_path = Path(tmpdir) / "graphrag_eval.ltdb"
        with latticedb.Database(
            db_path,
            create=True,
            enable_vectors=True,
            vector_dimensions=vector_dims,
            sync_mode="normal",
        ) as db:
            manifest = build_corpus(db, embed_mode=embed_mode, vector_dims=vector_dims)

            strategies: List[Tuple[str, Callable[[EvalQuestion], Tuple[List[int], int]]]] = [
                (
                    "1. BM25 Lexical Only (`db.fts_search`)",
                    lambda q: retrieve_bm25_only(db, q, manifest, k, max_tokens),
                ),
                (
                    f"2. Vector Search Only (`db.vector_search`, `{embed_mode}`)",
                    lambda q: retrieve_vector_only(
                        db, q, manifest, embed_mode, vector_dims, k, max_tokens
                    ),
                ),
                (
                    "3. Flat Hybrid (`BM25 + Vector RRF`, no graph)",
                    lambda q: retrieve_flat_hybrid_rrf(
                        db, q, manifest, embed_mode, vector_dims, k, max_tokens
                    ),
                ),
                (
                    "4. LatticeDB GraphRAG (`db.retrieve_context`)",
                    lambda q: retrieve_latticedb_graphrag(
                        db, q, manifest, embed_mode, vector_dims, k, max_tokens
                    ),
                ),
            ]

            reports: List[StrategyReport] = []
            categories = list(dict.fromkeys(q.category for q in manifest.questions))

            for strat_name, fn in strategies:
                # Warmup pass
                for q in manifest.questions[:4]:
                    fn(q)

                latencies_ms: List[float] = []
                recalls: List[float] = []
                completes: List[float] = []
                token_counts: List[int] = []
                cat_recalls: Dict[str, List[float]] = {c: [] for c in categories}
                cat_completes: Dict[str, List[float]] = {c: [] for c in categories}

                for run_idx in range(runs):
                    for q in manifest.questions:
                        t0 = time.perf_counter_ns()
                        retrieved_nids, est_tokens = fn(q)
                        elapsed_ms = (time.perf_counter_ns() - t0) / 1_000_000.0
                        latencies_ms.append(elapsed_ms)

                        if run_idx == 0:
                            gold_nids = {manifest.note_id_by_doc_id[d] for d in q.gold_doc_ids}
                            ret_set = set(retrieved_nids)
                            hits = len(gold_nids & ret_set)
                            rec = hits / float(len(gold_nids))
                            comp = 1.0 if hits == len(gold_nids) else 0.0
                            recalls.append(rec)
                            completes.append(comp)
                            token_counts.append(est_tokens)
                            cat_recalls[q.category].append(rec)
                            cat_completes[q.category].append(comp)

                latencies_ms.sort()
                by_cat = {
                    c: (
                        100.0 * statistics.mean(cat_recalls[c]),
                        100.0 * statistics.mean(cat_completes[c]),
                    )
                    for c in categories
                }
                reports.append(
                    StrategyReport(
                        name=strat_name,
                        evidence_recall_pct=100.0 * statistics.mean(recalls),
                        complete_answerability_pct=100.0 * statistics.mean(completes),
                        mean_tokens=float(statistics.mean(token_counts)),
                        p50_ms=_percentile(latencies_ms, 50.0),
                        p95_ms=_percentile(latencies_ms, 95.0),
                        by_category=by_cat,
                    )
                )

            return manifest, vector_dims, reports


def render_markdown(
    runs_by_mode: Sequence[Tuple[str, Optional[Tuple[int, str, str]], CorpusManifest, int, List[StrategyReport]]],
    k: int,
    max_tokens: int,
    timing_runs: int,
    bge_cached_note: str,
) -> str:
    first_manifest = runs_by_mode[0][2]
    ver = latticedb.version()
    machine = f"{platform.system()} {platform.release()} ({platform.machine()}), Python {platform.python_version()}"

    lines: List[str] = [
        "# Multi-Hop GraphRAG vs Flat RAG Accuracy & Latency Benchmark",
        "",
        "Reproducible head-to-head evaluation comparing flat lexical, flat vector, and flat hybrid retrieval against **LatticeDB's single-file embedded GraphRAG engine** (`tx.resolve_entity` + `db.retrieve_context`) under an identical node and prompt-token budget.",
        "",
        "| Parameter | Value |",
        "|---|---|",
        f"| **Engine Version** | LatticeDB `{ver}` (`liblattice` C ABI via Python `ctypes`) |",
        f"| **Environment** | `{machine}` |",
        f"| **Corpus Size** | **{first_manifest.total_nodes} nodes** ({first_manifest.total_notes} `:Note` documents + {first_manifest.total_entities} canonical `:System` entities) & **{first_manifest.total_edges} typed edges** |",
        f"| **Evaluation Queries** | **{len(first_manifest.questions)} multi-hop queries** across 4 failure modes of flat RAG (12 queries/category) |",
        f"| **Retrieval Budget** | **`k = {k}` nodes** / **`max_tokens = {max_tokens}` tokens** enforced identically across all 4 strategies |",
        f"| **Timing Methodology** | {timing_runs} timed passes over all {len(first_manifest.questions)} queries ({timing_runs * len(first_manifest.questions)} timed queries/strategy after warmup) |",
        "",
        "## Why Flat RAG Breaks on Connected & Evolving Knowledge",
        "",
        "Standard chunk-and-embed RAG ranks isolated text chunks independently by query similarity. In production engineering, incident response, and agent memory workloads, required evidence is routinely split across connected records that **share zero vocabulary or embedding similarity with the user's question**:",
        "",
        "1. **2-Hop Causal Incident Chains (`Note A -> Note B -> Note C`):** Question asks *\"Which principal engineering lead owns the service that triggered the billing double-charge outage?\"* `Note A` links the outage to `ledger-reconciler`; `Note B` maps `ledger-reconciler` to `Squad Meridian`; `Note C` records `Priya Nair` as lead of `Squad Meridian`. `Note B` and `Note C` share zero terms with *\"billing double-charge outage\"*, while comms/postmortem distractors repeat the outage keywords.",
        "2. **3-Hop Dependency & Governance Chains (`Workflow -> Worker -> Datastore Policy`):** Compliance mandates attach to backing storage clusters two hops downstream of user-facing workflows.",
        "3. **Entity Alias & Typo Fragmentation (`resolve_entity`):** Field reports cite `PG-16` or `K8s` while remediation runbooks contain `PosgreSQL` or `Kubernets` typos with disjoint sysctl/config terminology.",
        "4. **Temporal Supersession (`AS OF`):** Configuration policies evolve across 2024, 2025, and 2026 validity intervals (`[valid_from, valid_to)`). Time-unaware flat retrieval fills the top-`k` window with superseded or newer 2026 memos sharing identical keywords.",
        "",
    ]

    for mode_label, model_info, _manifest, dims, reports in runs_by_mode:
        mode_title = (
            f"Deterministic Offline `hash_embed` ({dims}-d)"
            if mode_label == "hash"
            else f"Local Neural GGUF `{mode_label}` ({dims}-d, backend `{model_info[1] if model_info else 'gguf'}`)"
        )
        lines.extend(
            [
                f"## Overall Results — {mode_title}",
                "",
                "| Retrieval Strategy | Gold Evidence Recall | All-Hop Complete Answerability | Mean Budget Used | Latency p50 | Latency p95 |",
                "|---|---:|---:|---:|---:|---:|",
            ]
        )
        for r in reports:
            lines.append(
                f"| {r.name} | **{r.evidence_recall_pct:.1f}%** | **{r.complete_answerability_pct:.1f}%** | {r.mean_tokens:.0f} tok | {r.p50_ms:.2f} ms | {r.p95_ms:.2f} ms |"
            )

        lines.extend(
            [
                "",
                f"### Breakdown by Challenge Category ({mode_title})",
                "",
                "Values show **`Gold Evidence Recall %` / `All-Hop Complete Answerability %`** under `k = "
                + f"{k}`, `max_tokens = {max_tokens}`:",
                "",
                "| Category (12 queries each) | BM25 Only | Vector Only | Flat Hybrid (RRF) | LatticeDB GraphRAG |",
                "|---|---:|---:|---:|---:|",
            ]
        )
        categories = list(reports[0].by_category.keys())
        for cat in categories:
            cells = []
            for idx, r in enumerate(reports):
                rec_c, comp_c = r.by_category[cat]
                cell = f"{rec_c:.1f}% / {comp_c:.1f}%"
                if idx == len(reports) - 1:
                    cell = f"**{cell}**"
                cells.append(cell)
            lines.append(f"| **{cat}** | " + " | ".join(cells) + " |")
        lines.append("")

    if bge_cached_note:
        lines.extend(
            [
                "> [!NOTE]",
                f"> {bge_cached_note}",
                "",
            ]
        )

    lines.extend(
        [
            "## Metric Definitions",
            "",
            "- **Gold Evidence Recall (%):** Fraction of ground-truth evidence documents required to answer a query that appear inside the retrieved `(k, max_tokens)` context window, averaged across all 48 queries.",
            "- **All-Hop Complete Answerability (%):** Strict exact-chain metric — `100%` for a query **only** when *every single required hop* (all 2 or 3 gold evidence notes) is simultaneously present in the retrieved budget so an LLM can answer without hallucinating missing links.",
            "- **Latency p50 / p95 (ms):** End-to-end wall-clock query latency measured through the public `liblattice` C ABI (including query embedding, entity resolution, BM25, HNSW, Forward-Push Personalized PageRank, `AS OF` filtering, and prompt formatting).",
            "",
            "## Reproducing",
            "",
            "Zero extra Python packages are required (runs directly with Python 3 `ctypes` against `zig-out/lib`):",
            "",
            "```bash",
            "# 1. Build liblattice in ReleaseFast mode",
            "zig build shared -Doptimize=ReleaseFast",
            "",
            "# 2. Run offline deterministic benchmark and regenerate this report",
            "python3 tests/benchmark/graphrag_eval.py --markdown docs/graphrag_benchmark.md",
            "",
            "# 3. Run with native GGUF bge-small neural embeddings (uses ~/.cache/latticedb/models or --pull-model)",
            "python3 tests/benchmark/graphrag_eval.py --embed-model bge-small --pull-model",
            "```",
            "",
        ]
    )
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Reproducible Multi-Hop GraphRAG vs Flat RAG Benchmark for LatticeDB"
    )
    parser.add_argument(
        "--embed-model",
        default="auto",
        help="Embedding backend: 'auto' (runs 'hash' + cached 'bge-small' if available), 'hash', or 'bge-small'",
    )
    parser.add_argument(
        "--pull-model",
        action="store_true",
        help="Download GGUF model into ~/.cache/latticedb/models if not already cached",
    )
    parser.add_argument("--k", type=int, default=5, help="Maximum retrieved nodes per query (default: 5)")
    parser.add_argument(
        "--max-tokens",
        type=int,
        default=600,
        help="Maximum prompt token budget per query (default: 600)",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=5,
        help="Number of timed evaluation passes over the query suite (default: 5)",
    )
    parser.add_argument(
        "--markdown",
        type=Path,
        default=None,
        help="Optional output path to write the formatted Markdown benchmark report",
    )
    parser.add_argument(
        "--json",
        type=Path,
        default=None,
        help="Optional output path to write machine-readable JSON results",
    )
    args = parser.parse_args()

    runs_by_mode: List[
        Tuple[str, Optional[Tuple[int, str, str]], CorpusManifest, int, List[StrategyReport]]
    ] = []
    bge_note = ""

    if args.embed_model == "hash":
        manifest, dims, rep = evaluate_mode("hash", args.k, args.max_tokens, args.runs)
        runs_by_mode.append(("hash", None, manifest, dims, rep))
    elif args.embed_model == "auto":
        manifest, dims, rep = evaluate_mode("hash", args.k, args.max_tokens, args.runs)
        runs_by_mode.append(("hash", None, manifest, dims, rep))
        bge_info = probe_local_model_cached("bge-small", pull=args.pull_model)
        if bge_info is not None:
            m_bge, d_bge, r_bge = evaluate_mode("bge-small", args.k, args.max_tokens, args.runs)
            runs_by_mode.append(("bge-small", bge_info, m_bge, d_bge, r_bge))
        else:
            bge_note = (
                "Offline/air-gapped run used LatticeDB's built-in deterministic `hash_embed` (128-d). "
                "To include native 384-d GGUF `bge-small` neural vector results side-by-side, cache or pull "
                "`bge-small` in `~/.cache/latticedb/models` and run "
                "`python3 tests/benchmark/graphrag_eval.py --embed-model auto --pull-model --markdown docs/graphrag_benchmark.md`."
            )
    else:
        info = probe_local_model_cached(args.embed_model, pull=args.pull_model)
        if info is None:
            print(
                f"Model {args.embed_model!r} is not cached locally (pass --pull-model with network access, or --embed-model hash).",
                file=sys.stderr,
            )
            return 2
        manifest, dims, rep = evaluate_mode(args.embed_model, args.k, args.max_tokens, args.runs)
        runs_by_mode.append((args.embed_model, info, manifest, dims, rep))

    md = render_markdown(runs_by_mode, args.k, args.max_tokens, args.runs, bge_note)
    print(md)

    if args.markdown is not None:
        args.markdown.parent.mkdir(parents=True, exist_ok=True)
        args.markdown.write_text(md, encoding="utf-8")

    if args.json is not None:
        payload = {
            "version": latticedb.version(),
            "k": args.k,
            "max_tokens": args.max_tokens,
            "runs": [
                {
                    "embed_mode": mode,
                    "vector_dimensions": dims,
                    "total_nodes": man.total_nodes,
                    "total_edges": man.total_edges,
                    "questions": len(man.questions),
                    "strategies": [
                        {
                            "name": s.name,
                            "evidence_recall_pct": round(s.evidence_recall_pct, 2),
                            "complete_answerability_pct": round(s.complete_answerability_pct, 2),
                            "mean_tokens": round(s.mean_tokens, 1),
                            "p50_ms": round(s.p50_ms, 3),
                            "p95_ms": round(s.p95_ms, 3),
                            "by_category": {
                                c: {
                                    "evidence_recall_pct": round(v[0], 2),
                                    "complete_answerability_pct": round(v[1], 2),
                                }
                                for c, v in s.by_category.items()
                            },
                        }
                        for s in strat_reports
                    ],
                }
                for mode, _info, man, dims, strat_reports in runs_by_mode
            ],
        }
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
