package latticedb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

const ChangesStream = "__lattice_changes"

type OnTrimmedPolicy string

const (
	OnTrimmedError OnTrimmedPolicy = "error"
	OnTrimmedReset OnTrimmedPolicy = "reset"
)

type ChangefeedHandler func(events []StreamRecord, tx *Tx) error

type ChangefeedWorkerOptions struct {
	// Consumer is the durable consumer name persisted on __lattice_changes.
	Consumer string
	// BatchSize is the maximum raw changefeed events read per batch (default 100).
	BatchSize uint
	// PollTimeout is the wait duration per background poll in Run (default 250ms).
	PollTimeout time.Duration
	// StartAfterSequence is used when Consumer has no saved offset yet (default 0).
	StartAfterSequence uint64
	// Kinds restricts delivered events to these event kinds when non-empty.
	Kinds []string
	// Labels restricts delivered node events to nodes carrying any listed label.
	Labels []string
	// EdgeTypes restricts delivered edge events to edges of any listed type.
	EdgeTypes []string
	// Properties restricts delivered events to property events with any listed key.
	Properties []string
	// IgnoreProperties skips property events with any listed key to prevent enrichment loops.
	IgnoreProperties []string
	// OnTrimmed controls recovery when retention trims past Consumer's offset (default OnTrimmedError).
	OnTrimmed OnTrimmedPolicy
}

type ChangefeedWorker struct {
	db                 *DB
	consumer           string
	handler            ChangefeedHandler
	batchSize          uint
	pollTimeoutMs      uint32
	startAfterSequence uint64
	kinds              map[string]struct{}
	labels             map[string]struct{}
	edgeTypes          map[string]struct{}
	properties         map[string]struct{}
	ignoreProperties   map[string]struct{}
	onTrimmed          OnTrimmedPolicy
}

func NewChangefeedWorker(
	db *DB,
	opts ChangefeedWorkerOptions,
	handler ChangefeedHandler,
) (*ChangefeedWorker, error) {
	if db == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "database must not be nil"}
	}
	if opts.Consumer == "" {
		return nil, &Error{Code: ErrorInvalidArg, Message: "consumer must not be empty"}
	}
	if handler == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "handler must not be nil"}
	}
	if opts.PollTimeout < 0 {
		return nil, &Error{Code: ErrorInvalidArg, Message: "poll timeout must not be negative"}
	}

	batchSize := opts.BatchSize
	if batchSize == 0 {
		batchSize = 100
	}

	pollTimeout := opts.PollTimeout
	if pollTimeout == 0 {
		pollTimeout = 250 * time.Millisecond
	}
	pollMs := uint64(pollTimeout / time.Millisecond)
	if pollMs == 0 {
		pollMs = 1
	}

	onTrimmed := opts.OnTrimmed
	if onTrimmed == "" {
		onTrimmed = OnTrimmedError
	}
	if onTrimmed != OnTrimmedError && onTrimmed != OnTrimmedReset {
		return nil, &Error{
			Code:    ErrorInvalidArg,
			Message: fmt.Sprintf("invalid OnTrimmed policy %q", onTrimmed),
		}
	}

	return &ChangefeedWorker{
		db:                 db,
		consumer:           opts.Consumer,
		handler:            handler,
		batchSize:          batchSize,
		pollTimeoutMs:      uint32(pollMs),
		startAfterSequence: opts.StartAfterSequence,
		kinds:              toStringSet(opts.Kinds),
		labels:             toStringSet(opts.Labels),
		edgeTypes:          toStringSet(opts.EdgeTypes),
		properties:         toStringSet(opts.Properties),
		ignoreProperties:   toStringSet(opts.IgnoreProperties),
		onTrimmed:          onTrimmed,
	}, nil
}

func (w *ChangefeedWorker) Consumer() string {
	return w.consumer
}

func (w *ChangefeedWorker) CurrentOffset() (uint64, error) {
	offset, ok, err := w.db.GetStreamOffset(ChangesStream, w.consumer)
	if err != nil {
		return 0, err
	}
	if !ok {
		return w.startAfterSequence, nil
	}
	return offset, nil
}

// Step reads at most one batch of changefeed events and atomically commits
// handler mutations together with the updated consumer offset.
func (w *ChangefeedWorker) Step(timeout time.Duration) (int, error) {
	if timeout < 0 {
		return 0, &Error{Code: ErrorInvalidArg, Message: "timeout must not be negative"}
	}
	_, matched, err := w.stepBatch(uint32(timeout / time.Millisecond))
	return matched, err
}

// Drain processes all currently available changefeed batches without waiting.
// Pass maxBatches <= 0 for no batch limit.
func (w *ChangefeedWorker) Drain(maxBatches int) (int, error) {
	totalMatched := 0
	batches := 0
	for {
		if maxBatches > 0 && batches >= maxBatches {
			break
		}
		rawCount, matched, err := w.stepBatch(0)
		if err != nil {
			return totalMatched, err
		}
		totalMatched += matched
		batches++
		if rawCount == 0 {
			break
		}
	}
	return totalMatched, nil
}

// Run continuously polls and processes changefeed batches until ctx is cancelled
// or an unrecoverable error occurs.
func (w *ChangefeedWorker) Run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, _, err := w.stepBatch(w.pollTimeoutMs)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
	}
}

func (w *ChangefeedWorker) stepBatch(timeoutMs uint32) (int, int, error) {
	afterSeq, err := w.CurrentOffset()
	if err != nil {
		return 0, 0, err
	}

	resetApplied := false
	batch, err := w.db.Changes(afterSeq, w.batchSize, timeoutMs)
	if err != nil {
		if !errors.Is(err, ErrChangesTrimmed) || w.onTrimmed != OnTrimmedReset {
			return 0, 0, err
		}
		resetApplied = true
		batch, err = w.db.Changes(0, w.batchSize, timeoutMs)
		if err != nil {
			return 0, 0, err
		}
	}

	if len(batch) == 0 {
		if resetApplied {
			if err := w.db.Update(func(tx *Tx) error {
				return tx.SetStreamOffset(ChangesStream, w.consumer, 0)
			}); err != nil {
				return 0, 0, err
			}
		}
		return 0, 0, nil
	}

	lastSeq := batch[len(batch)-1].Sequence
	matchedCount := 0
	err = w.db.Update(func(tx *Tx) error {
		matched, filterErr := w.filterBatch(batch, tx)
		if filterErr != nil {
			return filterErr
		}
		matchedCount = len(matched)
		if len(matched) > 0 {
			if handlerErr := w.handler(matched, tx); handlerErr != nil {
				return handlerErr
			}
		}
		return tx.SetStreamOffset(ChangesStream, w.consumer, lastSeq)
	})
	if err != nil {
		return 0, 0, err
	}
	return len(batch), matchedCount, nil
}

func (w *ChangefeedWorker) filterBatch(batch []StreamRecord, tx *Tx) ([]StreamRecord, error) {
	nodeLabelsCache := make(map[NodeID]map[string]struct{})
	edgeTypeCache := make(map[EdgeID]string)

	if w.labels != nil {
		for _, rec := range batch {
			payload, ok := rec.Payload.(map[string]Value)
			if ok && rec.Kind == "node.label_add" {
				if nid, okID := payloadIntID(payload["node_id"]); okID {
					if lbl, okLbl := payload["label"].(string); okLbl {
						set := nodeLabelsCache[NodeID(nid)]
						if set == nil {
							set = make(map[string]struct{})
							nodeLabelsCache[NodeID(nid)] = set
						}
						set[lbl] = struct{}{}
					}
				}
			}
		}
	}

	if w.edgeTypes != nil {
		for _, rec := range batch {
			if payload, ok := rec.Payload.(map[string]Value); ok {
				if eid, okID := payloadIntID(payload["edge_id"]); okID {
					if etype, okType := payload["type"].(string); okType {
						edgeTypeCache[EdgeID(eid)] = etype
					}
				}
			}
		}
	}

	matched := make([]StreamRecord, 0, len(batch))
	for _, rec := range batch {
		ok, err := w.matchesRecord(rec, tx, nodeLabelsCache, edgeTypeCache)
		if err != nil {
			return nil, err
		}
		if ok {
			matched = append(matched, rec)
		}
	}
	return matched, nil
}

func (w *ChangefeedWorker) matchesRecord(
	rec StreamRecord,
	tx *Tx,
	nodeLabelsCache map[NodeID]map[string]struct{},
	edgeTypeCache map[EdgeID]string,
) (bool, error) {
	if w.kinds != nil {
		if _, ok := w.kinds[rec.Kind]; !ok {
			return false, nil
		}
	}

	payload, _ := rec.Payload.(map[string]Value)
	propKey, hasPropKey := payload["key"].(string)

	if w.ignoreProperties != nil && hasPropKey {
		if _, ignored := w.ignoreProperties[propKey]; ignored {
			return false, nil
		}
	}

	if w.properties != nil {
		if !hasPropKey {
			return false, nil
		}
		if _, allowed := w.properties[propKey]; !allowed {
			return false, nil
		}
	}

	if w.labels == nil && w.edgeTypes == nil {
		return true, nil
	}

	entity, _ := payload["entity"].(string)
	if entity == "" {
		if strings.HasPrefix(rec.Kind, "edge.") {
			entity = "edge"
		} else if strings.HasPrefix(rec.Kind, "node.") {
			entity = "node"
		}
	}

	switch entity {
	case "node":
		if w.labels == nil {
			return false, nil
		}
		if evLabel, ok := payload["label"].(string); ok {
			if _, match := w.labels[evLabel]; match {
				return true, nil
			}
		}
		if nid, ok := payloadIntID(payload["node_id"]); ok {
			labels, err := resolveWorkerNodeLabels(NodeID(nid), tx, nodeLabelsCache)
			if err != nil {
				return false, err
			}
			for lbl := range labels {
				if _, match := w.labels[lbl]; match {
					return true, nil
				}
			}
		}
		return false, nil

	case "edge":
		if w.edgeTypes == nil {
			return false, nil
		}
		if evType, ok := payload["type"].(string); ok {
			_, match := w.edgeTypes[evType]
			return match, nil
		}
		if eid, ok := payloadIntID(payload["edge_id"]); ok {
			if cached, exists := edgeTypeCache[EdgeID(eid)]; exists {
				_, match := w.edgeTypes[cached]
				return match, nil
			}
		}
		return false, nil
	default:
		return false, nil
	}
}

func resolveWorkerNodeLabels(
	nodeID NodeID,
	tx *Tx,
	cache map[NodeID]map[string]struct{},
) (map[string]struct{}, error) {
	merged := make(map[string]struct{})
	for k := range cache[nodeID] {
		merged[k] = struct{}{}
	}
	node, err := tx.GetNode(nodeID)
	if err != nil {
		return nil, err
	}
	if node != nil {
		for _, lbl := range node.Labels {
			merged[lbl] = struct{}{}
		}
	}
	cache[nodeID] = merged
	return merged, nil
}

func payloadIntID(v Value) (uint64, bool) {
	switch id := v.(type) {
	case int64:
		return uint64(id), true
	case uint64:
		return id, true
	case int:
		return uint64(id), true
	default:
		return 0, false
	}
}

func toStringSet(items []string) map[string]struct{} {
	if len(items) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(items))
	for _, item := range items {
		out[item] = struct{}{}
	}
	return out
}
