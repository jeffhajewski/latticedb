package latticedb

import (
	"errors"
	"fmt"

	cgobridge "github.com/jeffhajewski/latticedb/bindings/go/internal/cgo"
)

type Tx struct {
	db       *DB
	raw      *cgobridge.Tx
	readOnly bool
	active   bool
}

func (tx *Tx) IsReadOnly() bool {
	return tx != nil && tx.readOnly
}

func (tx *Tx) IsActive() bool {
	return tx != nil && tx.active
}

func (tx *Tx) Commit() error {
	if tx == nil || !tx.active || tx.raw == nil {
		return ErrInactiveTx
	}
	err := wrapError(tx.raw.Commit())
	// A commit that fails with ErrorTxnAborted has retired the native handle,
	// so there is nothing left to roll back. Any other failure leaves the
	// transaction open for Rollback.
	if err == nil || errors.Is(err, &Error{Code: ErrorTxnAborted}) {
		tx.raw = nil
		tx.active = false
	}
	return err
}

func (tx *Tx) Rollback() error {
	if tx == nil || !tx.active || tx.raw == nil {
		return nil
	}
	err := wrapError(tx.raw.Rollback())
	if err == nil {
		tx.raw = nil
		tx.active = false
	}
	return err
}

// CreateNode creates a node. A property whose value is nil is left out, as in
// Cypher's CREATE.
func (tx *Tx) CreateNode(opts CreateNodeOptions) (Node, error) {
	if err := tx.ensureWritable(); err != nil {
		return Node{}, err
	}

	var nodeID uint64
	var err error
	if len(opts.Labels) > 0 {
		nodeID, err = tx.raw.CreateNode(opts.Labels[0])
	} else {
		nodeID, err = tx.raw.CreateNode("")
	}
	if err != nil {
		return Node{}, wrapError(err)
	}

	for _, label := range opts.Labels[1:] {
		if err := wrapError(tx.raw.AddNodeLabel(nodeID, label)); err != nil {
			return Node{}, err
		}
	}

	for key, value := range opts.Properties {
		if err := wrapError(tx.raw.SetNodeProperty(nodeID, key, value)); err != nil {
			return Node{}, err
		}
	}

	return Node{
		ID:         NodeID(nodeID),
		Labels:     append([]string(nil), opts.Labels...),
		Properties: storedValues(opts.Properties),
	}, nil
}

// DeleteNode deletes a node. A node that still has relationships is not
// deleted: the call returns ErrorHasRelationships, as Cypher's DELETE does,
// since deleting it alone would leave edges pointing at nothing. Use
// DetachDeleteNode to delete them with it. Deleting a node that does not exist
// does nothing.
func (tx *Tx) DeleteNode(nodeID NodeID) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	return wrapError(tx.raw.DeleteNode(uint64(nodeID)))
}

// DetachDeleteNode deletes a node and every relationship it has, as Cypher's
// DETACH DELETE does. All of it is part of the transaction.
func (tx *Tx) DetachDeleteNode(nodeID NodeID) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	return wrapError(tx.raw.DetachDeleteNode(uint64(nodeID)))
}

func (tx *Tx) NodeExists(nodeID NodeID) (bool, error) {
	if err := tx.ensureActive(); err != nil {
		return false, err
	}
	exists, err := tx.raw.NodeExists(uint64(nodeID))
	return exists, wrapError(err)
}

// GetNode returns a node with its labels and all of its properties, or nil if it
// does not exist. To read one property of a node, GetProperty is cheaper.
func (tx *Tx) GetNode(nodeID NodeID) (*Node, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, err
	}

	exists, err := tx.raw.NodeExists(uint64(nodeID))
	if err != nil {
		return nil, wrapError(err)
	}
	if !exists {
		return nil, nil
	}

	labels, err := tx.raw.GetNodeLabels(uint64(nodeID))
	if err != nil {
		return nil, wrapError(err)
	}

	properties, err := tx.raw.GetNodeProperties(uint64(nodeID))
	if err != nil {
		return nil, wrapError(err)
	}

	return &Node{
		ID:         nodeID,
		Labels:     labels,
		Properties: properties,
	}, nil
}

// SetProperty sets a property on a node. A nil value removes the property, as
// Cypher's SET n.x = null does; removing one the node does not have does
// nothing. (Up to 0.18.0 it stored the nil as a null property.)
func (tx *Tx) SetProperty(nodeID NodeID, key string, value Value) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	return wrapError(tx.raw.SetNodeProperty(uint64(nodeID), key, value))
}

// SetVector sets the node's vector. key must be "embedding" or "". It
// returns ErrorUnsupported when the database was created without a vector
// index, or for another key, and ErrorInvalidArg for a vector without the
// index's dimensions or with a NaN or infinite element.
func (tx *Tx) SetVector(nodeID NodeID, key string, vector []float32) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	err := tx.raw.SetNodeVector(uint64(nodeID), key, vector)
	// Another key is refused as unsupported before the index is looked at.
	if key != "embedding" && key != "" {
		return wrapError(err)
	}
	return wrapVectorError(err, "set a vector")
}

// GetVector returns the node's vector as this transaction sees it, with ok
// false when the node has none. key must be "embedding" or "", as in
// SetVector. A node that does not exist returns ErrorNotFound.
//
// Under the cosine metric, the default, a committed vector reads back scaled
// to unit length: {3, 4} reads back as {0.6, 0.8}. The direction, and so every
// cosine distance, is unchanged. Under the euclidean and dot-product metrics it
// reads back as stored. A vector set earlier in this transaction reads back as
// written.
func (tx *Tx) GetVector(nodeID NodeID, key string) ([]float32, bool, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, false, err
	}
	vector, err := tx.raw.GetNodeVector(uint64(nodeID), key)
	if err != nil {
		return nil, false, wrapError(err)
	}
	return vector, vector != nil, nil
}

// RemoveVector removes the node's vector. The node keeps its labels and
// properties; vector search no longer returns it. Removing a vector the node
// does not have does nothing. A node that does not exist returns
// ErrorNotFound.
func (tx *Tx) RemoveVector(nodeID NodeID, key string) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	return wrapError(tx.raw.RemoveNodeVector(uint64(nodeID), key))
}

// HasVector performs an O(1) zero-copy existence probe checking whether nodeID
// currently holds a vector under key (defaults to "embedding" when key == "",
// or checks a declared scoped vector property on nodeID's labels).
// Returns ErrorNotFound if nodeID does not exist in this transaction.
func (tx *Tx) HasVector(nodeID NodeID, key string) (bool, error) {
	if err := tx.ensureActive(); err != nil {
		return false, err
	}
	if key == "" {
		key = "embedding"
	}
	ok, err := tx.raw.HasNodeVector(uint64(nodeID), key)
	return ok, wrapError(err)
}

func (tx *Tx) GetProperty(nodeID NodeID, key string) (Value, bool, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, false, err
	}
	value, ok, err := tx.raw.GetNodeProperty(uint64(nodeID), key)
	return value, ok, wrapError(err)
}

// FindNodesByLabelProperty returns node IDs from a required explicit equality
// index. The call returns ErrorUnsupported when the index does not exist.
func (tx *Tx) FindNodesByLabelProperty(
	label, property string,
	value Value,
	limit uint,
) ([]NodeID, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, err
	}

	ids, err := tx.raw.FindNodesByLabelProperty(label, property, value, limit)
	if err != nil {
		return nil, wrapError(err)
	}
	out := make([]NodeID, len(ids))
	for i, id := range ids {
		out[i] = NodeID(id)
	}
	return out, nil
}

// CreateEdge creates an edge. It returns ErrorNotFound if either node does not
// exist as this transaction sees it. A property whose value is nil is left out.
func (tx *Tx) CreateEdge(sourceID, targetID NodeID, edgeType string, opts CreateEdgeOptions) (Edge, error) {
	if err := tx.ensureWritable(); err != nil {
		return Edge{}, err
	}

	edgeID, err := tx.raw.CreateEdge(uint64(sourceID), uint64(targetID), edgeType)
	if err != nil {
		return Edge{}, wrapError(err)
	}

	for key, value := range opts.Properties {
		if err := wrapError(tx.raw.SetEdgeProperty(edgeID, key, value)); err != nil {
			return Edge{}, err
		}
	}

	return Edge{
		ID:         EdgeID(edgeID),
		SourceID:   sourceID,
		TargetID:   targetID,
		Type:       edgeType,
		Properties: storedValues(opts.Properties),
	}, nil
}

func (tx *Tx) DeleteEdge(sourceID, targetID NodeID, edgeType string) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	return wrapError(tx.raw.DeleteEdge(uint64(sourceID), uint64(targetID), edgeType))
}

// SetEdgeProperty sets a property on an edge. A nil value removes the
// property, as SetProperty does.
func (tx *Tx) SetEdgeProperty(edgeID EdgeID, key string, value Value) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	return wrapError(tx.raw.SetEdgeProperty(uint64(edgeID), key, value))
}

func (tx *Tx) GetEdgeProperty(edgeID EdgeID, key string) (Value, bool, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, false, err
	}
	value, ok, err := tx.raw.GetEdgeProperty(uint64(edgeID), key)
	return value, ok, wrapError(err)
}

func (tx *Tx) RemoveEdgeProperty(edgeID EdgeID, key string) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	return wrapError(tx.raw.RemoveEdgeProperty(uint64(edgeID), key))
}

// FindEdgesByTypeProperty returns edge IDs from a required explicit equality
// index. The call returns ErrorUnsupported when the index does not exist.
func (tx *Tx) FindEdgesByTypeProperty(
	edgeType, property string,
	value Value,
	limit uint,
) ([]EdgeID, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, err
	}

	ids, err := tx.raw.FindEdgesByTypeProperty(edgeType, property, value, limit)
	if err != nil {
		return nil, wrapError(err)
	}
	out := make([]EdgeID, len(ids))
	for i, id := range ids {
		out[i] = EdgeID(id)
	}
	return out, nil
}

func (tx *Tx) GetOutgoingEdges(nodeID NodeID) ([]Edge, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, err
	}
	records, err := tx.raw.GetOutgoingEdges(uint64(nodeID))
	if err != nil {
		return nil, wrapError(err)
	}
	return tx.edgesWithProperties(records)
}

func (tx *Tx) GetIncomingEdges(nodeID NodeID) ([]Edge, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, err
	}
	records, err := tx.raw.GetIncomingEdges(uint64(nodeID))
	if err != nil {
		return nil, wrapError(err)
	}
	return tx.edgesWithProperties(records)
}

func (tx *Tx) GetOutgoingEdgesByType(nodeID NodeID, edgeType string, limit uint) ([]Edge, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, err
	}
	records, err := tx.raw.GetOutgoingEdgesByType(uint64(nodeID), edgeType, limit)
	if err != nil {
		return nil, wrapError(err)
	}
	return tx.edgesWithProperties(records)
}

func (tx *Tx) GetIncomingEdgesByType(nodeID NodeID, edgeType string, limit uint) ([]Edge, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, err
	}
	records, err := tx.raw.GetIncomingEdgesByType(uint64(nodeID), edgeType, limit)
	if err != nil {
		return nil, wrapError(err)
	}
	return tx.edgesWithProperties(records)
}

// BatchInsertNodes inserts multiple labeled, property-bearing nodes in a single
// FFI call and returns their assigned IDs. A property whose value is nil is
// left out, matching CreateNode and Cypher's CREATE.
func (tx *Tx) BatchInsertNodes(nodes []CreateNodeOptions) ([]NodeID, error) {
	if err := tx.ensureWritable(); err != nil {
		return nil, err
	}
	if len(nodes) == 0 {
		return []NodeID{}, nil
	}
	specs := make([]cgobridge.BatchNodeSpec, len(nodes))
	for i, n := range nodes {
		specs[i] = cgobridge.BatchNodeSpec{
			Labels:     n.Labels,
			Properties: n.Properties,
		}
	}
	nodeIDs, err := tx.raw.BatchInsertNodes(specs)
	if err != nil {
		return nil, wrapError(err)
	}
	out := make([]NodeID, len(nodeIDs))
	for i, nodeID := range nodeIDs {
		out[i] = NodeID(nodeID)
	}
	return out, nil
}

// BatchInsertEdges inserts multiple typed, property-bearing relationships in a
// single FFI call and returns their assigned IDs. A property whose value is nil
// is left out, matching CreateEdge and Cypher's CREATE.
func (tx *Tx) BatchInsertEdges(edges []BatchEdgeSpec) ([]EdgeID, error) {
	if err := tx.ensureWritable(); err != nil {
		return nil, err
	}
	if len(edges) == 0 {
		return []EdgeID{}, nil
	}
	specs := make([]cgobridge.BatchEdgeSpec, len(edges))
	for i, e := range edges {
		specs[i] = cgobridge.BatchEdgeSpec{
			Source:     uint64(e.SourceID),
			Target:     uint64(e.TargetID),
			Type:       e.Type,
			Properties: e.Properties,
		}
	}
	edgeIDs, err := tx.raw.BatchInsertEdges(specs)
	if err != nil {
		return nil, wrapError(err)
	}
	out := make([]EdgeID, len(edgeIDs))
	for i, edgeID := range edgeIDs {
		out[i] = EdgeID(edgeID)
	}
	return out, nil
}

// ResolveEntity resolves an entity surface form against existing nodes (exact,
// alias, length-guarded Levenshtein fuzzy, or HNSW semantic similarity) and
// optionally creates the canonical entity atomically.
func (tx *Tx) ResolveEntity(opts ResolveEntityOptions) (ResolveEntityResult, error) {
	if err := tx.ensureActive(); err != nil {
		return ResolveEntityResult{}, err
	}
	createIfMissing := !tx.readOnly
	if opts.CreateIfMissing != nil {
		createIfMissing = *opts.CreateIfMissing
	}
	recordAlias := !tx.readOnly
	if opts.RecordAlias != nil {
		recordAlias = *opts.RecordAlias
	}
	if createIfMissing {
		if err := tx.ensureWritable(); err != nil {
			return ResolveEntityResult{}, err
		}
	}
	qVec := opts.QueryVector
	if len(qVec) == 0 && (opts.UseLocalEmbed || opts.EmbedModel != "") && opts.Name != "" {
		embedded, err := NativeEmbed(opts.Name, opts.EmbedModel)
		if err != nil {
			return ResolveEntityResult{}, err
		}
		qVec = embedded
	}
	res, err := tx.raw.ResolveEntity(cgobridge.ResolveEntityOptions{
		Label:             opts.Label,
		Name:              opts.Name,
		NameProperty:      opts.NameProperty,
		AliasesProperty:   opts.AliasesProperty,
		DisableAliases:    opts.DisableAliases,
		VectorProperty:    opts.VectorProperty,
		QueryVector:       qVec,
		MaxEditDistance:   opts.MaxEditDistance,
		DisableFuzzy:      opts.DisableFuzzy,
		MaxVectorDistance: opts.MaxVectorDistance,
		UseHashEmbed:      opts.UseHashEmbed,
		CreateIfMissing:   createIfMissing,
		RecordAlias:       recordAlias,
	})
	if err != nil {
		return ResolveEntityResult{}, wrapError(err)
	}
	var kind EntityMatchKind
	switch res.MatchKind {
	case 1:
		kind = EntityMatchExact
	case 2:
		kind = EntityMatchAlias
	case 3:
		kind = EntityMatchFuzzy
	case 4:
		kind = EntityMatchSemantic
	case 5:
		kind = EntityMatchCreated
	default:
		kind = EntityMatchNone
	}
	return ResolveEntityResult{
		Found:      res.Found,
		Created:    res.Created,
		NodeID:     NodeID(res.NodeID),
		MatchKind:  kind,
		Confidence: res.Confidence,
	}, nil
}

// UpsertNodeByKey performs an O(1) idempotent node create-or-update using a
// required declared (label, keyProperty) equality index. Returns ErrorUnsupported
// when no (label, keyProperty) index is declared.
func (tx *Tx) UpsertNodeByKey(
	label, keyProperty string,
	keyValue Value,
	properties map[string]Value,
) (UpsertNodeResult, error) {
	if err := tx.ensureWritable(); err != nil {
		return UpsertNodeResult{}, err
	}
	nodeID, created, err := tx.raw.UpsertNodeByKey(label, keyProperty, keyValue, properties)
	if err != nil {
		return UpsertNodeResult{}, wrapError(err)
	}
	return UpsertNodeResult{
		NodeID:  NodeID(nodeID),
		Created: created,
	}, nil
}

// AssertTemporalEdge performs SQL:2011-style functional temporal relationship
// assertion and active interval supersession.
func (tx *Tx) AssertTemporalEdge(opts TemporalEdgeOptions) (TemporalEdgeResult, error) {
	if err := tx.ensureWritable(); err != nil {
		return TemporalEdgeResult{}, err
	}
	edgeID, supersededCount, err := tx.raw.AssertTemporalEdge(cgobridge.TemporalEdgeOptions{
		SourceID:                  uint64(opts.SourceID),
		TargetID:                  uint64(opts.TargetID),
		EdgeType:                  opts.EdgeType,
		ValidFromMS:               opts.ValidFromMS,
		Properties:                opts.Properties,
		DisableSupersedeActive:    opts.DisableSupersedeActive,
		DisableCoalesceSameTarget: opts.DisableCoalesceSameTarget,
		ValidFromKey:              opts.ValidFromKey,
		ValidToKey:                opts.ValidToKey,
	})
	if err != nil {
		return TemporalEdgeResult{}, wrapError(err)
	}
	return TemporalEdgeResult{
		EdgeID:          EdgeID(edgeID),
		SupersededCount: supersededCount,
	}, nil
}

// ForgetClosure performs transitive provenance cascade invalidation across
// owned child edges and incoming provenance edges in tombstone (default) or
// hard-delete mode.
func (tx *Tx) ForgetClosure(rootNodeIDs []NodeID, opts ForgetClosureOptions) (ForgetClosureStats, error) {
	if err := tx.ensureWritable(); err != nil {
		return ForgetClosureStats{}, err
	}
	var hardDelete bool
	switch opts.Mode {
	case ForgetTombstone:
		hardDelete = false
	case ForgetHardDelete:
		hardDelete = true
	default:
		return ForgetClosureStats{}, &Error{
			Code:    ErrorInvalidArg,
			Message: fmt.Sprintf("latticedb: unknown forget mode %d", int(opts.Mode)),
		}
	}
	rawRoots := make([]uint64, len(rootNodeIDs))
	for i, id := range rootNodeIDs {
		rawRoots[i] = uint64(id)
	}
	var hasTS bool
	var tsMS int64
	if opts.TimestampMS != nil {
		hasTS = true
		tsMS = *opts.TimestampMS
	}
	rootsProcessed, derivedAffected, err := tx.raw.ForgetClosure(rawRoots, cgobridge.ForgetClosureOptions{
		HardDelete:                   hardDelete,
		ChildEdgeTypes:               opts.ChildEdgeTypes,
		UseCustomChildEdgeTypes:      opts.UseCustomChildEdgeTypes || opts.ChildEdgeTypes != nil,
		ProvenanceEdgeTypes:          opts.ProvenanceEdgeTypes,
		UseCustomProvenanceEdgeTypes: opts.UseCustomProvenanceEdgeTypes || opts.ProvenanceEdgeTypes != nil,
		PreserveProperty:             opts.PreserveProperty,
		RemoveLabels:                 opts.RemoveLabels,
		HasTimestampMS:               hasTS,
		TimestampMS:                  tsMS,
	})
	if err != nil {
		return ForgetClosureStats{}, wrapError(err)
	}
	return ForgetClosureStats{
		RootsProcessed:  rootsProcessed,
		DerivedAffected: derivedAffected,
	}, nil
}

// BatchInsertVectors inserts multiple vector-bearing nodes in a single call.
// It returns ErrorUnsupported, and creates no node, when the database was
// created without a vector index.
func (tx *Tx) BatchInsertVectors(label string, vectors [][]float32) ([]NodeID, error) {
	if err := tx.ensureWritable(); err != nil {
		return nil, err
	}
	nodeIDs, err := tx.raw.BatchInsert(label, vectors)
	if err != nil {
		return nil, wrapVectorError(err, "insert nodes with vectors")
	}
	out := make([]NodeID, len(nodeIDs))
	for i, nodeID := range nodeIDs {
		out[i] = NodeID(nodeID)
	}
	return out, nil
}

// Deprecated: use BatchInsertVectors.
func (tx *Tx) BatchInsert(label string, vectors [][]float32) ([]NodeID, error) {
	return tx.BatchInsertVectors(label, vectors)
}

// VectorSearchIndex searches one declared scoped (label, property) vector index
// within this transaction's snapshot.
func (tx *Tx) VectorSearchIndex(label, property string, vector []float32, opts VectorSearchOptions) ([]VectorSearchResult, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, err
	}
	opts = opts.withDefaults()

	results, err := tx.raw.VectorSearchIndex(label, property, vector, opts.K, opts.EfSearch)
	if err != nil {
		return nil, wrapError(err)
	}

	out := make([]VectorSearchResult, 0, len(results))
	for _, result := range results {
		out = append(out, VectorSearchResult{
			NodeID:   NodeID(result.NodeID),
			Distance: result.Distance,
		})
	}
	return out, nil
}

// VectorSearchFiltered runs a pre-filtered HNSW vector similarity search within
// this transaction's snapshot, pushing filterProperty == filterValue directly
// into the index search. Pass "" for label and vectorProperty to search the
// global vector index.
func (tx *Tx) VectorSearchFiltered(
	label, vectorProperty string,
	vector []float32,
	k uint32,
	efSearch uint16,
	filterProperty string,
	filterValue Value,
) ([]VectorSearchResult, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, err
	}
	results, err := tx.raw.VectorSearchFiltered(label, vectorProperty, vector, k, efSearch, filterProperty, filterValue)
	if err != nil {
		if label == "" && vectorProperty == "" {
			return nil, wrapVectorError(err, "search vectors")
		}
		return nil, wrapError(err)
	}
	out := make([]VectorSearchResult, 0, len(results))
	for _, result := range results {
		out = append(out, VectorSearchResult{
			NodeID:   NodeID(result.NodeID),
			Distance: result.Distance,
		})
	}
	return out, nil
}

// FTSSearchFiltered runs a pre-filtered BM25 full-text search within this
// transaction's snapshot, pushing filterProperty == filterValue directly into
// posting-list top-K evaluation.
func (tx *Tx) FTSSearchFiltered(
	label, property, query string,
	limit uint32,
	filterProperty string,
	filterValue Value,
) ([]FTSSearchResult, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, err
	}
	results, err := tx.raw.FTSSearchFiltered(label, property, query, limit, filterProperty, filterValue)
	if err != nil {
		return nil, wrapError(err)
	}
	return convertFTSResults(results), nil
}

func (tx *Tx) PublishStream(stream, kind string, payload Value) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	return wrapError(tx.raw.PublishStream(stream, kind, payload))
}

func (tx *Tx) PublishStreamGetSequence(stream, kind string, payload Value) (uint64, error) {
	if err := tx.ensureWritable(); err != nil {
		return 0, err
	}
	sequence, err := tx.raw.PublishStreamGetSequence(stream, kind, payload)
	return sequence, wrapError(err)
}

func (tx *Tx) SetStreamOffset(stream, consumer string, sequence uint64) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	return wrapError(tx.raw.SetStreamOffset(stream, consumer, sequence))
}

func (tx *Tx) TrimStream(stream string, beforeSequence uint64) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	return wrapError(tx.raw.TrimStream(stream, beforeSequence))
}

func (tx *Tx) Query(cypher string, params map[string]Value) (QueryResult, error) {
	if err := tx.ensureActive(); err != nil {
		return QueryResult{}, err
	}
	result, err := tx.raw.Query(cypher, params)
	if err != nil {
		return QueryResult{}, wrapError(err)
	}
	return QueryResult{
		Columns: result.Columns,
		Rows:    result.Rows,
	}, nil
}

func (tx *Tx) ensureActive() error {
	if tx == nil || !tx.active || tx.raw == nil {
		return ErrInactiveTx
	}
	return nil
}

func (tx *Tx) PersonalizedPageRank(seeds []NodeID, opts PPROptions) ([]PPRNode, error) {
	weighted := make([]PPRSeed, len(seeds))
	for i, id := range seeds {
		weighted[i] = PPRSeed{NodeID: id, Weight: 1.0}
	}
	return tx.PersonalizedPageRankWeighted(weighted, opts)
}

func (tx *Tx) PersonalizedPageRankWeighted(seeds []PPRSeed, opts PPROptions) ([]PPRNode, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, err
	}
	ids := make([]uint64, len(seeds))
	weights := make([]float64, len(seeds))
	for i, s := range seeds {
		ids[i] = uint64(s.NodeID)
		if s.Weight == 0 {
			weights[i] = 1.0
		} else {
			weights[i] = s.Weight
		}
	}
	rawNodes, err := tx.raw.PersonalizedPageRank(
		ids,
		weights,
		opts.Damping,
		opts.Epsilon,
		opts.MaxHops,
		opts.MaxResults,
		opts.PenalizeHubs,
	)
	if err != nil {
		return nil, wrapError(err)
	}
	return convertPPRNodes(rawNodes), nil
}

func (tx *Tx) RetrieveContext(opts ContextOptions) (ContextResult, error) {
	if err := tx.ensureActive(); err != nil {
		return ContextResult{}, err
	}
	rawRes, err := tx.raw.RetrieveContext(toCGOContextOptions(opts))
	if err != nil {
		return ContextResult{}, wrapError(err)
	}
	return convertContextResult(rawRes), nil
}

// SetCommunitySummary attaches a custom thematic summary to a :Community node
// inside this write transaction, clearing dirty=false and stamping summarized_at.
func (tx *Tx) SetCommunitySummary(communityNodeID NodeID, summary string) error {
	if err := tx.ensureWritable(); err != nil {
		return err
	}
	return wrapError(tx.raw.SetCommunitySummary(uint64(communityNodeID), summary))
}

// PutBlob stores raw bytes as a BLAKE3-deduplicated immutable blob in this write transaction.
func (tx *Tx) PutBlob(data []byte, isText bool) (Span, error) {
	if err := tx.ensureWritable(); err != nil {
		return Span{}, err
	}
	sp, err := tx.raw.PutBlob(data, isText)
	if err != nil {
		return Span{}, wrapError(err)
	}
	return sp, nil
}

// PutTextBlob stores UTF-8 text as a BLAKE3-deduplicated immutable blob in this write transaction.
func (tx *Tx) PutTextBlob(text string) (Span, error) {
	return tx.PutBlob([]byte(text), true)
}

// ReadSpan streams [sliceOffset .. sliceOffset + maxLen) within span inside this transaction snapshot.
func (tx *Tx) ReadSpan(span Span, sliceOffset, maxLen uint32) ([]byte, error) {
	if err := tx.ensureActive(); err != nil {
		return nil, err
	}
	if tx.db == nil || tx.db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	data, _, err := tx.raw.ReadSpan(tx.db.raw, span, sliceOffset, maxLen)
	if err != nil {
		return nil, wrapError(err)
	}
	return data, nil
}

// ReadSpanText streams a UTF-8 slice of span inside this transaction snapshot.
func (tx *Tx) ReadSpanText(span Span, sliceOffset, maxLen uint32) (string, error) {
	data, err := tx.ReadSpan(span, sliceOffset, maxLen)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func (tx *Tx) ensureWritable() error {
	if err := tx.ensureActive(); err != nil {
		return err
	}
	if tx.readOnly {
		return ErrReadOnlyTx
	}
	return nil
}

// edgesWithProperties turns edge records into edges, reading each one's
// properties.
func (tx *Tx) edgesWithProperties(records []cgobridge.EdgeRecord) ([]Edge, error) {
	edges := make([]Edge, 0, len(records))
	for _, record := range records {
		properties, err := tx.raw.GetEdgeProperties(record.ID)
		if err != nil {
			return nil, wrapError(err)
		}
		edges = append(edges, Edge{
			ID:         EdgeID(record.ID),
			SourceID:   NodeID(record.SourceID),
			TargetID:   NodeID(record.TargetID),
			Type:       record.Type,
			Properties: properties,
		})
	}
	return edges, nil
}

// storedValues copies the properties a create call stores: a nil value
// stores nothing, as in Cypher, so the returned node or edge leaves it out.
func storedValues(values map[string]Value) map[string]Value {
	stored := make(map[string]Value, len(values))
	for key, value := range values {
		if value != nil {
			stored[key] = value
		}
	}
	return stored
}
