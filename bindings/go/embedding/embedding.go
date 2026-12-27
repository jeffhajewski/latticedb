// Package embedding provides optional embedding helpers for LatticeDB.
//
// The core database API lives in the parent latticedb package. This package
// groups convenience helpers for generating or fetching vectors so new code can
// keep the graph/vector/text database surface separate from embedding-specific
// utilities.
package embedding

import latticedb "github.com/jeffhajewski/latticedb/bindings/go"

type Client = latticedb.EmbeddingClient

type APIFormat = latticedb.EmbeddingAPIFormat

const (
	APIFormatOllama = latticedb.EmbeddingAPIFormatOllama
	APIFormatOpenAI = latticedb.EmbeddingAPIFormatOpenAI
)

type Config = latticedb.EmbeddingConfig

func Hash(text string, dimensions uint16) ([]float32, error) {
	return latticedb.HashEmbed(text, dimensions)
}

func HashEmbed(text string, dimensions uint16) ([]float32, error) {
	return latticedb.HashEmbed(text, dimensions)
}

type ModelInfo = latticedb.NativeEmbedModelInfo

// Native generates an L2-normalized embedding locally using LatticeDB's built-in
// GGUF BERT engine (Apple Accelerate AMX, Apple Metal GPU, or cross-platform SIMD).
// Pass model == "" for the default preset ("bge-small" or $LATTICE_EMBED_MODEL).
func Native(text string, model string) ([]float32, error) {
	return latticedb.NativeEmbed(text, model)
}

// NativeBatch embeds multiple strings in one packed native GGUF forward pass.
func NativeBatch(texts []string, model string) ([][]float32, error) {
	return latticedb.NativeEmbedBatch(texts, model)
}

// NativeInfo inspects or pre-pulls a local GGUF embedding model.
func NativeInfo(model string, pullIfMissing bool) (ModelInfo, error) {
	return latticedb.NativeEmbedInfo(model, pullIfMissing)
}

// NativeRerank scores candidate documents against query in [0.0, 1.0] locally
// using LatticeDB's built-in GGUF cross-encoder reranker (or bi-encoder fallback).
func NativeRerank(query string, docs []string, model string) ([]float32, error) {
	return latticedb.NativeRerank(query, docs, model)
}

func NewClient(config Config) (*Client, error) {
	return latticedb.NewEmbeddingClient(config)
}

func NewEmbeddingClient(config Config) (*Client, error) {
	return latticedb.NewEmbeddingClient(config)
}
