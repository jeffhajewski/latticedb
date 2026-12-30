"""Coverage tests for Python Transaction search/forget paths and LlamaIndex/LangChain adapters."""

from __future__ import annotations

from types import SimpleNamespace

import numpy as np
import pytest

from latticedb import Database
from latticedb.embedding import hash_embed
from latticedb.integrations.langchain import (
    LatticeChatMessageHistory,
    LatticeGraphRAGRetriever,
    LatticeSandboxManager,
    LatticeVectorStore,
    create_lattice_agent_tools,
)
from latticedb.integrations.llamaindex import (
    LatticeLlamaRetriever,
    LatticePropertyGraphStore,
    SimpleGraphNode,
    SimpleRelation,
)


def test_transaction_filtered_fuzzy_search_and_custom_forget_closure() -> None:
    with Database(":memory:") as db:
        db.create_node_fts_index("Doc", "body")
        db.create_node_vector_index("Doc", "embedding", dimensions=32, metric="cosine")

        v_alpha = hash_embed("postgresql wal checkpointing durability", dimensions=32)
        v_beta = hash_embed("distributed raft consensus election", dimensions=32)

        with db.write() as txn:
            n_alpha = txn.create_node(
                labels=["Doc", "Live"],
                properties={
                    "tenant": "acme",
                    "body": "PostgreSQL WAL checkpointing durability guide",
                    "keep": "preserved-tag",
                },
            )
            txn.set_vector(n_alpha.id, "embedding", v_alpha)

            n_beta = txn.create_node(
                labels=["Doc", "Live"],
                properties={
                    "tenant": "other",
                    "body": "Distributed Raft consensus leader election",
                },
            )
            txn.set_vector(n_beta.id, "embedding", v_beta)

            child = txn.create_node(labels=["Chunk", "Live"], properties={"text": "derived"})
            fact = txn.create_node(labels=["Fact", "Live"], properties={"claim": "wal"})
            txn.create_edge(n_alpha.id, child.id, "CUSTOM_CHILD")
            txn.create_edge(fact.id, child.id, "CUSTOM_PROV")

            # Parameterized numpy vector query inside Transaction.query
            qrows = list(
                txn.query(
                    "MATCH (d:Doc) WHERE d.embedding <=> $v < 1.5 RETURN d.tenant AS t",
                    parameters={"v": v_alpha, "tenant": "acme"},
                )
            )
            assert len(qrows) >= 1

            # Transaction-scoped filtered vector, filtered FTS, and fuzzy FTS search
            vhits = txn.vector_search_filtered(
                v_alpha,
                "tenant",
                "acme",
                k=5,
                label="Doc",
                prop="embedding",
            )
            assert [h.node_id for h in vhits] == [n_alpha.id]

            # Non-contiguous float64 list/slice coercion path
            v_strided = np.asarray(v_alpha, dtype=np.float64)[::-1][::-1]
            assert len(txn.vector_search(v_strided, k=2, label="Doc", prop="embedding")) == 2

            fhits = txn.fts_search_filtered("Doc", "body", "checkpointing", "tenant", "acme")
            assert [h.node_id for h in fhits] == [n_alpha.id]

            fuzzy_hits = txn.fts_search_fuzzy(
                "Doc",
                "body",
                "postgrsql",
                limit=5,
                max_distance=2,
                min_term_length=4,
            )
            assert any(h.node_id == n_alpha.id for h in fuzzy_hits)

            with pytest.raises(ValueError):
                txn.vector_search(v_alpha, filter_value="acme")
            with pytest.raises(ValueError):
                txn.vector_search(v_alpha, label="Doc")
            with pytest.raises(ValueError):
                txn.fts_search("Doc", "body", "wal", filter_value="acme")

            # Custom forget_closure edge types, preserve_property, remove_labels, and timestamp_ms
            fstats = txn.forget_closure(
                [n_alpha.id],
                mode="tombstone",
                child_edge_types=["CUSTOM_CHILD"],
                provenance_edge_types=["CUSTOM_PROV"],
                preserve_property="keep",
                remove_labels=["Live"],
                timestamp_ms=1_735_000_000_000,
            )
            assert fstats.roots_processed == 1
            assert fstats.derived_affected >= 2

            empty_stats = txn.forget_closure(
                [n_beta.id],
                mode="tombstone",
                child_edge_types=[],
                provenance_edge_types=[],
            )
            assert empty_stats.roots_processed == 1
            txn.commit()


def test_llamaindex_property_graph_store_triplets_rel_map_and_vector_queries() -> None:
    with Database(":memory:") as db:
        store = LatticePropertyGraphStore(
            db,
            dimensions=32,
            embedder=lambda text: hash_embed(text, dimensions=32),
        )
        assert store.client is db
        assert store.db is db

        store.upsert_nodes(
            [
                {
                    "id": "svc:api",
                    "label": "Service",
                    "name": "ApiGateway",
                    "text": "Edge HTTP API gateway handling purchase orders",
                    "properties": {"tier": "edge", "region": "us-east"},
                },
                SimpleGraphNode(
                    id_="svc:pg",
                    label="Service",
                    name="PostgresPrimary",
                    text="Primary transactional WAL storage cluster",
                    properties={"tier": "storage", "region": "us-east"},
                ),
                {
                    "id": "team:core",
                    "label": "Team",
                    "name": "CoreInfra",
                    "text": "Core infrastructure reliability engineering",
                    "properties": {"tier": "org"},
                },
            ]
        )

        # Static + temporal relations + relation property update
        store.upsert_relations([])
        store.upsert_relations(
            [
                {
                    "source_id": "svc:api",
                    "target_id": "svc:pg",
                    "source_label": "Service",
                    "target_label": "Service",
                    "label": "DEPENDS_ON",
                    "properties": {"critical": True},
                },
                {
                    "source_id": "svc:api",
                    "target_id": "svc:pg",
                    "label": "DEPENDS_ON",
                    "properties": {"critical": True, "latency_ms": 2},
                },
                SimpleRelation(
                    label="OWNED_BY",
                    source_id="svc:pg",
                    target_id="team:core",
                    properties={"valid_from_ms": 1_000},
                ),
                {
                    "source_id": "svc:api",
                    "target_id": "svc:new_endpoint",
                    "label": "CALLS",
                },
            ]
        )

        # Triplets with entity_names, relation_names, properties, and ids filters
        all_triplets = store.get_triplets()
        assert len(all_triplets) >= 3
        dep_triplets = store.get_triplets(
            entity_names=["ApiGateway"],
            relation_names=["DEPENDS_ON"],
            properties={"tier": "edge"},
            ids=["svc:api"],
        )
        assert len(dep_triplets) == 1

        # Multi-hop rel_map traversal (None seeds, string/object seeds, temporal filters)
        assert store.get_rel_map(depth=0) == []
        full_map = store.get_rel_map(None, depth=2, limit=10)
        assert len(full_map) >= 3
        seeded_map = store.get_rel_map(
            ["svc:api", SimpleNamespace(id="svc:pg")],
            depth=2,
            limit=10,
            ignore_rels=["CALLS"],
            active_only=True,
            as_of_ms=2_000,
        )
        assert len(seeded_map) >= 1

        # Structured Cypher query
        rows = store.structured_query(
            "MATCH (s:Service {tier: $tier}) RETURN s.name AS name",
            param_map={"tier": "edge"},
        )
        assert rows == [{"name": "ApiGateway"}]

        # Vector queries: string, duck-typed VectorStoreQuery with MetadataFilters, and raw vector
        nodes_s, scores_s = store.vector_query("purchase orders HTTP gateway", similarity_top_k=2)
        assert len(nodes_s) >= 1 and len(scores_s) == len(nodes_s)

        mock_query = SimpleNamespace(
            query_str="transactional WAL storage",
            query_embedding=None,
            similarity_top_k=2,
            filters=SimpleNamespace(
                filters=[SimpleNamespace(key="region", value="us-east")]
            ),
        )
        nodes_q, scores_q = store.vector_query(mock_query, label="Service")
        assert len(nodes_q) >= 1 and len(scores_q) == len(nodes_q)

        raw_q = hash_embed("WAL storage", dimensions=32)
        mock_emb_query = SimpleNamespace(query_embedding=raw_q, similarity_top_k=2, filters=None)
        nodes_e, _ = store.vector_query(mock_emb_query)
        assert len(nodes_e) >= 1
        assert store.vector_query(raw_q, similarity_top_k=0) == ([], [])

        # Retriever + delete paths
        retriever = LatticeLlamaRetriever(
            store,
            fts_label="Service",
            fts_property="text",
            use_hash_embed=True,
            max_hops=2,
            max_tokens=512,
        )
        retrieved = retriever.retrieve("which service depends on WAL storage?")
        assert len(retrieved) >= 1

        got_nodes = store.get(ids=["svc:api"])
        assert len(got_nodes) == 1
        got_filtered = store.get(properties={"tier": "storage"})
        assert len(got_filtered) == 1
        store.delete(ids=["svc:new_endpoint"])


def test_langchain_sandbox_toolset_vectorstore_and_chat_history() -> None:
    with Database(":memory:") as db:
        # VectorStore + Retriever
        vs = LatticeVectorStore(db, label="Note", dimensions=32)
        added_ids = vs.add_texts(
            ["Checkout service hit PostgreSQL pool saturation", "Redis cache warm-up completed"],
            metadatas=[{"env": "prod", "sev": 1}, {"env": "staging", "sev": 3}],
        )
        assert len(added_ids) == 2

        docs = vs.similarity_search("PostgreSQL pool saturation", k=2, filter={"env": "prod"})
        assert len(docs) == 1 and "PostgreSQL" in docs[0].page_content

        scored = vs.similarity_search_with_score("Redis cache", k=2)
        assert len(scored) >= 1

        vec_ret = vs.as_retriever(search_kwargs={"k": 1, "filter": {"env": "prod"}})
        assert len(vec_ret.invoke("PostgreSQL")) == 1

        # GraphRAG retriever
        gr_ret = LatticeGraphRAGRetriever(
            db,
            fts_label="Note",
            fts_property="text",
            use_hash_embed=True,
            filter_property="env",
            filter_value="prod",
        )
        gr_docs = gr_ret.invoke("pool saturation")
        assert len(gr_docs) >= 1

        # Chat history
        hist = LatticeChatMessageHistory(db, session_id="cov-sess")
        hist.add_user_message("Investigate INC-99")
        hist.add_ai_message("Checking checkout connection pool.")
        assert len(hist.messages) == 2
        hist.clear()
        assert len(hist.messages) == 0

        # Sandbox manager + agent toolset
        with LatticeSandboxManager(db) as sandbox:
            assert sandbox.base_db is db
            b_name = sandbox.fork_branch("exp-1")
            assert b_name == "exp-1"
            assert sandbox.get_db("exp-1").is_open
            assert sandbox.list_branches() == ["exp-1"]
            assert sandbox.discard_branch("exp-1") is True
            assert sandbox.discard_branch("nonexistent") is False

            auto_branch = sandbox.fork_branch()
            sandbox.get_db(auto_branch).query("CREATE (:Scratch {ok: true})")
            diff = sandbox.diff_branch(auto_branch)
            assert isinstance(diff, dict)
            mstats = sandbox.merge_branch(auto_branch)
            assert mstats.nodes_added >= 1
            with pytest.raises(KeyError):
                sandbox.merge_branch("main")

        tools = create_lattice_agent_tools(
            db,
            embedder=lambda text: hash_embed(text, dimensions=32),
        )
        assert len(tools.names()) >= 4
        assert len(tools.openai_tools()) == len(tools)
        assert len(tools.to_langchain_tools()) == len(tools)
        first_name = tools.names()[0]
        assert first_name in tools
        assert tools[first_name].name == first_name
        assert getattr(tools, first_name).name == first_name
        with pytest.raises(AttributeError):
            _ = tools.no_such_tool_xyz
        with pytest.raises(KeyError):
            tools.execute("no_such_tool_xyz", "{}")

        # Exercise agent tools end-to-end (entity, temporal fact, recall, branch/merge, cypher, forget)
        ent = tools.execute(
            "remember_entity",
            {
                "name": "ApiGateway",
                "label": "Service",
                "properties": {"tier": "edge"},
                "aliases": ["api-gw"],
            },
        )
        assert ent["created"] is True
        fact = tools.execute(
            "assert_temporal_fact",
            {
                "source": "ApiGateway",
                "relation": "USES_DB",
                "target": "PostgresPrimary",
                "source_label": "Service",
                "target_label": "Service",
                "valid_from_ms": 1_000,
                "properties": {"pool_size": 32},
            },
        )
        assert fact["edge_id"] > 0
        recalled = tools.execute(
            "recall_graph_context",
            {"query": "ApiGateway PostgresPrimary", "max_hops": 2, "max_tokens": 512},
        )
        assert recalled["node_count"] >= 0

        fork_res = tools.execute("fork_branch", {"name": "agent-try"})
        assert fork_res["branch"] == "agent-try"
        tools.execute(
            "cypher_query",
            {
                "cypher": "CREATE (:Scratch {tag: $tag})",
                "parameters": {"tag": "branched"},
                "branch": "agent-try",
            },
        )
        merged_res = tools.execute("merge_branch", {"name": "agent-try"})
        assert merged_res["nodes_added"] >= 1

        # Execute cypher_query tool via JSON string
        res = tools["cypher_query"].invoke(
            '{"cypher": "MATCH (n:Scratch) RETURN count(n) AS c"}',
        )
        assert res["rows"][0]["c"] >= 2
        forgotten = tools.execute(
            "forget_provenance",
            {"root_node_ids": [ent["node_id"]], "mode": "tombstone"},
        )
        assert forgotten["roots_processed"] == 1
        with pytest.raises(ValueError):
            tools["cypher_query"].invoke("[1, 2, 3]")

        vs.delete(ids=[added_ids[1]])
