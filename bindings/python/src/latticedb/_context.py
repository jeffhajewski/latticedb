"""Internal FFI marshaling helpers for Personalized PageRank and GraphRAG context retrieval."""

from __future__ import annotations

import ctypes
import json
from ctypes import POINTER, byref, c_bool, c_double, c_size_t, c_uint16, c_void_p
from typing import TYPE_CHECKING, Any, List, Mapping, Optional, Sequence, Union

from latticedb._bindings import (
    LATTICE_ERROR_UNSUPPORTED,
    LATTICE_VALUE_NULL,
    LatticeContextOptions,
    LatticeContextOptionsV2,
    LatticeContextOptionsV3,
    LatticeContextOptionsV4,
    LatticeNodeId,
    LatticeUnsupportedError,
    check_error,
    get_lib,
    python_to_value,
)
from latticedb.types import ContextEdge, ContextNode, ContextResult, PprNode

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray


def exec_personalized_pagerank(
    handle: c_void_p,
    *,
    is_txn: bool,
    seeds: Union[Sequence[int], Mapping[int, float]],
    damping: float = 0.85,
    epsilon: float = 1e-4,
    max_hops: int = 3,
    max_results: int = 50,
    penalize_hubs: bool = False,
) -> List[PprNode]:
    lib = get_lib()
    if not getattr(lib, "_has_context_retrieval", False):
        raise LatticeUnsupportedError(
            "the native library does not support personalized_pagerank",
            LATTICE_ERROR_UNSUPPORTED,
        )

    if isinstance(seeds, Mapping):
        seed_ids_list = [int(k) for k in seeds.keys()]
        seed_weights_list: Optional[List[float]] = [float(v) for v in seeds.values()]
    else:
        seed_ids_list = [int(n) for n in seeds]
        seed_weights_list = None

    seed_count = len(seed_ids_list)
    if seed_count > 0:
        ids_arr = (LatticeNodeId * seed_count)(*seed_ids_list)
        ids_ptr = ctypes.cast(ids_arr, POINTER(LatticeNodeId))
    else:
        ids_arr = None
        ids_ptr = POINTER(LatticeNodeId)()

    if seed_weights_list is not None and seed_count > 0:
        weights_arr = (c_double * seed_count)(*seed_weights_list)
        weights_ptr = ctypes.cast(weights_arr, POINTER(c_double))
    else:
        weights_arr = None
        weights_ptr = POINTER(c_double)()

    result_ptr = c_void_p()
    fn = lib._lib.lattice_graph_ppr_txn if is_txn else lib._lib.lattice_graph_ppr
    code = fn(
        handle,
        ids_ptr,
        weights_ptr,
        seed_count,
        float(damping),
        float(epsilon),
        int(max_hops),
        int(max_results),
        bool(penalize_hubs),
        byref(result_ptr),
    )
    del ids_arr, weights_arr
    check_error(code)

    try:
        count = int(lib._lib.lattice_ppr_result_count(result_ptr))
        out: List[PprNode] = []
        for idx in range(count):
            nid = LatticeNodeId()
            score = c_double()
            hop = c_uint16()
            is_seed = c_bool()
            code = lib._lib.lattice_ppr_result_get(
                result_ptr,
                idx,
                byref(nid),
                byref(score),
                byref(hop),
                byref(is_seed),
            )
            check_error(code)
            out.append(
                PprNode(
                    node_id=int(nid.value),
                    score=float(score.value),
                    hop=int(hop.value),
                    is_seed=bool(is_seed.value),
                )
            )
        return out
    finally:
        if result_ptr.value:
            lib._lib.lattice_ppr_result_free(result_ptr)


def exec_retrieve_context(
    handle: c_void_p,
    *,
    is_txn: bool,
    query: Optional[str] = None,
    query_vector: Optional[Union["NDArray[np.float32]", Sequence[float]]] = None,
    seeds: Optional[Sequence[int]] = None,
    fts_label: Optional[str] = None,
    fts_property: Optional[str] = None,
    vector_label: Optional[str] = None,
    vector_property: Optional[str] = None,
    use_hash_embed: bool = False,
    damping: float = 0.85,
    epsilon: float = 1e-4,
    max_hops: int = 2,
    max_nodes: int = 25,
    max_tokens: int = 2000,
    penalize_hubs: bool = True,
    active_only: bool = False,
    as_of_ms: Optional[int] = None,
    recency_half_life_ms: int = 0,
    reference_time_ms: Optional[int] = None,
    recency_property: Optional[str] = None,
    importance_property: Optional[str] = None,
    importance_weight: float = 0.0,
    use_local_embed: bool = False,
    embed_model: Optional[str] = None,
    use_local_rerank: bool = False,
    rerank_model: Optional[str] = None,
    rerank_property: Optional[str] = None,
    window_start_ms: Optional[int] = None,
    window_end_ms: Optional[int] = None,
    window_strict: bool = False,
    filter_property: Optional[str] = None,
    filter_value: Any = None,
) -> ContextResult:
    lib = get_lib()
    if not getattr(lib, "_has_context_retrieval", False):
        raise LatticeUnsupportedError(
            "the native library does not support retrieve_context",
            LATTICE_ERROR_UNSUPPORTED,
        )
    if filter_property is None and filter_value is not None:
        raise ValueError("filter_property is required when filter_value is provided")

    use_v4 = bool(getattr(lib, "_has_context_retrieval_v4", False))
    use_v3 = bool(getattr(lib, "_has_context_retrieval_v3", False))
    use_v2 = bool(getattr(lib, "_has_context_retrieval_v2", False))
    if not use_v4 and (
        window_start_ms is not None
        or window_end_ms is not None
        or window_strict
        or filter_property is not None
    ):
        raise LatticeUnsupportedError(
            "lattice_retrieve_context_v4 is required for window_start_ms, "
            "window_end_ms, window_strict, and filter_property",
            LATTICE_ERROR_UNSUPPORTED,
        )

    keepalive: List[Any] = []
    if use_v4:
        opts: Any = LatticeContextOptionsV4()
        opts.struct_size = ctypes.sizeof(LatticeContextOptionsV4)
    elif use_v3:
        opts = LatticeContextOptionsV3()
        opts.struct_size = ctypes.sizeof(LatticeContextOptionsV3)
    elif use_v2:
        opts = LatticeContextOptionsV2()
        opts.struct_size = ctypes.sizeof(LatticeContextOptionsV2)
    else:
        opts = LatticeContextOptions()

    if query is not None:
        q_bytes = query.encode("utf-8")
        keepalive.append(q_bytes)
        opts.query_text = q_bytes
        opts.query_text_len = len(q_bytes)

    if fts_label is not None:
        fl_bytes = fts_label.encode("utf-8")
        keepalive.append(fl_bytes)
        opts.fts_label = fl_bytes

    if fts_property is not None:
        fp_bytes = fts_property.encode("utf-8")
        keepalive.append(fp_bytes)
        opts.fts_property = fp_bytes

    if vector_label is not None:
        vl_bytes = vector_label.encode("utf-8")
        keepalive.append(vl_bytes)
        opts.vector_label = vl_bytes

    if vector_property is not None:
        vp_bytes = vector_property.encode("utf-8")
        keepalive.append(vp_bytes)
        opts.vector_property = vp_bytes

    if query_vector is not None:
        import numpy as np

        vec_np = np.ascontiguousarray(query_vector, dtype=np.float32)
        keepalive.append(vec_np)
        opts.query_vector = vec_np.ctypes.data_as(POINTER(ctypes.c_float))
        opts.query_vector_dims = int(len(vec_np))

    if seeds:
        seed_list = [int(n) for n in seeds]
        seed_arr = (LatticeNodeId * len(seed_list))(*seed_list)
        keepalive.append(seed_arr)
        opts.seed_node_ids = ctypes.cast(seed_arr, POINTER(LatticeNodeId))
        opts.seed_count = len(seed_list)

    opts.damping = float(damping)
    opts.epsilon = float(epsilon)
    opts.max_hops = int(max_hops)
    opts.max_nodes = int(max_nodes)
    opts.max_tokens = int(max_tokens)
    opts.penalize_hubs = bool(penalize_hubs)
    opts.use_hash_embed = bool(use_hash_embed)
    opts.active_only = bool(active_only)
    opts.has_as_of_ms = as_of_ms is not None
    opts.as_of_ms = int(as_of_ms) if as_of_ms is not None else 0

    if use_v4 or use_v3 or use_v2:
        opts.recency_half_life_ms = max(0, int(recency_half_life_ms))
        opts.has_reference_time_ms = reference_time_ms is not None
        opts.reference_time_ms = int(reference_time_ms) if reference_time_ms is not None else 0
        if recency_property is not None:
            rp_bytes = recency_property.encode("utf-8")
            keepalive.append(rp_bytes)
            opts.recency_property = rp_bytes
        if importance_property is not None:
            ip_bytes = importance_property.encode("utf-8")
            keepalive.append(ip_bytes)
            opts.importance_property = ip_bytes
        opts.importance_weight = float(importance_weight)

    if use_v4 or use_v3:
        opts.use_local_embed = bool(use_local_embed)
        if embed_model is not None:
            em_bytes = embed_model.encode("utf-8")
            keepalive.append(em_bytes)
            opts.embed_model = em_bytes
        opts.use_local_rerank = bool(use_local_rerank)
        if rerank_model is not None:
            rm_bytes = rerank_model.encode("utf-8")
            keepalive.append(rm_bytes)
            opts.rerank_model = rm_bytes
        if rerank_property is not None:
            rprop_bytes = rerank_property.encode("utf-8")
            keepalive.append(rprop_bytes)
            opts.rerank_property = rprop_bytes

    if use_v4:
        opts.has_window_start = window_start_ms is not None
        opts.window_start_ms = int(window_start_ms) if window_start_ms is not None else 0
        opts.has_window_end = window_end_ms is not None
        opts.window_end_ms = int(window_end_ms) if window_end_ms is not None else 0
        opts.window_strict = bool(window_strict)
        if filter_property is not None:
            fprop_bytes = filter_property.encode("utf-8")
            keepalive.append(fprop_bytes)
            opts.filter_property = fprop_bytes
            keepalive.extend(python_to_value(filter_value, opts.filter_value))
        else:
            opts.filter_value.type = LATTICE_VALUE_NULL

    result_ptr = c_void_p()
    if use_v4:
        fn = (
            lib._lib.lattice_retrieve_context_txn_v4
            if is_txn
            else lib._lib.lattice_retrieve_context_v4
        )
    elif use_v3:
        fn = (
            lib._lib.lattice_retrieve_context_txn_v3
            if is_txn
            else lib._lib.lattice_retrieve_context_v3
        )
    elif use_v2:
        fn = (
            lib._lib.lattice_retrieve_context_txn_v2
            if is_txn
            else lib._lib.lattice_retrieve_context_v2
        )
    else:
        fn = lib._lib.lattice_retrieve_context_txn if is_txn else lib._lib.lattice_retrieve_context
    code = fn(handle, byref(opts), byref(result_ptr))
    del keepalive
    check_error(code)

    try:
        json_ptr = c_void_p()
        json_len = c_size_t()
        code = lib._lib.lattice_context_result_json(
            result_ptr, byref(json_ptr), byref(json_len)
        )
        check_error(code)
        raw_json = (
            ctypes.string_at(json_ptr.value, json_len.value).decode("utf-8")
            if json_ptr.value and json_len.value
            else "{}"
        )
        payload: Any = json.loads(raw_json)
        nodes = [
            ContextNode(
                id=int(n["id"]),
                score=float(n["score"]),
                hop=int(n["hop"]),
                is_seed=bool(n["is_seed"]),
                labels=list(n.get("labels", [])),
                properties=dict(n.get("properties", {})),
            )
            for n in payload.get("nodes", [])
        ]
        edges = [
            ContextEdge(
                id=int(e["id"]),
                source_id=int(e["source"]),
                target_id=int(e["target"]),
                edge_type=str(e["type"]),
                properties=dict(e.get("properties", {})),
            )
            for e in payload.get("edges", [])
        ]
        return ContextResult(
            nodes=nodes,
            edges=edges,
            text=str(payload.get("text", "")),
            estimated_tokens=int(payload.get("estimated_tokens", 0)),
            truncated=bool(payload.get("truncated", False)),
        )
    finally:
        if result_ptr.value:
            lib._lib.lattice_context_result_free(result_ptr)
