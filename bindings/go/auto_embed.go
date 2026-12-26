package latticedb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"
)

type EmbedFunc func(text string) ([]float32, error)

type AutoEmbedderOptions struct {
	Label            string
	SourceProperty   string
	SourceProperties []string
	VectorProperty   string
	Dimensions       uint16
	Embedder         EmbedFunc
	IndexOptions     VectorIndexOptions
	SkipEnsureIndex  bool
	Separator        string
	Consumer         string
	BatchSize        uint
	PollTimeout      time.Duration
	OnTrimmed        OnTrimmedPolicy
}

type AutoEmbedder struct {
	db               *DB
	label            string
	sourceProperties []string
	sourceSet        map[string]struct{}
	vectorProperty   string
	dimensions       uint16
	embedFn          EmbedFunc
	separator        string
	worker           *ChangefeedWorker
	embeddedCount    atomic.Uint64
}

func NewAutoEmbedder(db *DB, opts AutoEmbedderOptions) (*AutoEmbedder, error) {
	if db == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "database must not be nil"}
	}
	if opts.Label == "" {
		return nil, &Error{Code: ErrorInvalidArg, Message: "label must not be empty"}
	}

	var sources []string
	if len(opts.SourceProperties) > 0 {
		for _, p := range opts.SourceProperties {
			if p != "" {
				sources = append(sources, p)
			}
		}
	} else if opts.SourceProperty != "" {
		sources = []string{opts.SourceProperty}
	}
	if len(sources) == 0 {
		return nil, &Error{Code: ErrorInvalidArg, Message: "source property must not be empty"}
	}

	vecProp := opts.VectorProperty
	if vecProp == "" {
		vecProp = "embedding"
	}
	dims := opts.Dimensions
	if dims == 0 {
		dims = 128
	}
	sep := opts.Separator
	if sep == "" {
		sep = "\n\n"
	}

	embedFn := opts.Embedder
	if embedFn == nil {
		embedFn = func(text string) ([]float32, error) {
			return HashEmbed(text, dims)
		}
	}

	if !opts.SkipEnsureIndex {
		exists, err := db.HasNodeVectorIndex(opts.Label, vecProp)
		if err != nil {
			return nil, err
		}
		if !exists {
			if err := db.CreateNodeVectorIndex(opts.Label, vecProp, dims, opts.IndexOptions); err != nil {
				return nil, err
			}
		}
	}

	sourceSet := make(map[string]struct{}, len(sources))
	for _, s := range sources {
		sourceSet[s] = struct{}{}
	}

	consumer := opts.Consumer
	if consumer == "" {
		consumer = fmt.Sprintf("__auto_embed:%s:%s", opts.Label, vecProp)
	}

	ae := &AutoEmbedder{
		db:               db,
		label:            opts.Label,
		sourceProperties: sources,
		sourceSet:        sourceSet,
		vectorProperty:   vecProp,
		dimensions:       dims,
		embedFn:          embedFn,
		separator:        sep,
	}

	worker, err := NewChangefeedWorker(db, ChangefeedWorkerOptions{
		Consumer:         consumer,
		BatchSize:        opts.BatchSize,
		PollTimeout:      opts.PollTimeout,
		Kinds:            []string{"node.property_set", "node.property_remove", "node.label_add", "node.label_remove"},
		Labels:           []string{opts.Label},
		IgnoreProperties: []string{vecProp},
		OnTrimmed:        opts.OnTrimmed,
	}, ae.handleEvents)
	if err != nil {
		return nil, err
	}
	ae.worker = worker
	return ae, nil
}

func (db *DB) AutoEmbed(opts AutoEmbedderOptions) (*AutoEmbedder, error) {
	return NewAutoEmbedder(db, opts)
}

func (ae *AutoEmbedder) Consumer() string {
	return ae.worker.Consumer()
}

func (ae *AutoEmbedder) EmbeddedCount() uint64 {
	return ae.embeddedCount.Load()
}

func (ae *AutoEmbedder) Backfill(force bool) (int, error) {
	ids, err := ae.db.GetNodesByLabel(ae.label)
	if err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	updated := 0
	err = ae.db.Update(func(tx *Tx) error {
		for _, nodeID := range ids {
			node, err := tx.GetNode(nodeID)
			if err != nil {
				return err
			}
			if node == nil {
				continue
			}
			if !force {
				_, hasVec, err := tx.GetVector(nodeID, ae.vectorProperty)
				if err != nil {
					return err
				}
				if hasVec {
					continue
				}
			}
			text, err := ae.extractText(tx, nodeID)
			if err != nil {
				return err
			}
			if text != "" {
				vec, err := ae.computeVector(text)
				if err != nil {
					return err
				}
				if err := tx.SetVector(nodeID, ae.vectorProperty, vec); err != nil {
					return err
				}
				updated++
			}
		}
		return nil
	})
	return updated, err
}

func (ae *AutoEmbedder) Step(timeout time.Duration) (int, error) {
	return ae.worker.Step(timeout)
}

func (ae *AutoEmbedder) Drain(maxBatches int) (int, error) {
	return ae.worker.Drain(maxBatches)
}

func (ae *AutoEmbedder) Run(ctx context.Context) error {
	return ae.worker.Run(ctx)
}

func (ae *AutoEmbedder) computeVector(text string) ([]float32, error) {
	vec, err := ae.embedFn(text)
	if err != nil {
		return nil, err
	}
	ae.embeddedCount.Add(1)
	return vec, nil
}

func (ae *AutoEmbedder) extractText(tx *Tx, nodeID NodeID) (string, error) {
	parts := make([]string, 0, len(ae.sourceProperties))
	for _, prop := range ae.sourceProperties {
		val, ok, err := tx.GetProperty(nodeID, prop)
		if err != nil {
			return "", err
		}
		if ok {
			if s, isStr := val.(string); isStr {
				trimmed := strings.TrimSpace(s)
				if trimmed != "" {
					parts = append(parts, trimmed)
				}
			}
		}
	}
	return strings.Join(parts, ae.separator), nil
}

func isIgnorableVectorRemoveError(err error) bool {
	if err == nil {
		return true
	}
	var le *Error
	if errors.As(err, &le) {
		return le.Code == ErrorNotFound || le.Code == ErrorUnsupported
	}
	return false
}

func (ae *AutoEmbedder) handleEvents(events []StreamRecord, tx *Tx) error {
	var candidates []NodeID
	seen := make(map[NodeID]struct{})

	for _, ev := range events {
		payload, ok := ev.Payload.(map[string]Value)
		if !ok {
			continue
		}
		if ev.Kind == "node.property_set" || ev.Kind == "node.property_remove" {
			key, isStr := payload["key"].(string)
			if !isStr {
				continue
			}
			if _, watched := ae.sourceSet[key]; !watched {
				continue
			}
		}
		if rawID, okID := payloadIntID(payload["node_id"]); okID {
			nid := NodeID(rawID)
			if _, dup := seen[nid]; !dup {
				seen[nid] = struct{}{}
				candidates = append(candidates, nid)
			}
		}
	}

	for _, nodeID := range candidates {
		node, err := tx.GetNode(nodeID)
		if err != nil {
			return err
		}
		if node == nil {
			continue
		}
		hasLabel := false
		for _, lbl := range node.Labels {
			if lbl == ae.label {
				hasLabel = true
				break
			}
		}
		if !hasLabel {
			if err := tx.RemoveVector(nodeID, ae.vectorProperty); !isIgnorableVectorRemoveError(err) {
				return err
			}
			continue
		}

		text, err := ae.extractText(tx, nodeID)
		if err != nil {
			return err
		}
		if text != "" {
			vec, err := ae.computeVector(text)
			if err != nil {
				return err
			}
			if err := tx.SetVector(nodeID, ae.vectorProperty, vec); err != nil {
				return err
			}
		} else {
			if err := tx.RemoveVector(nodeID, ae.vectorProperty); !isIgnorableVectorRemoveError(err) {
				return err
			}
		}
	}
	return nil
}
