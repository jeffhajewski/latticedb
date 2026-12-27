package latticedb

import cgobridge "github.com/jeffhajewski/latticedb/bindings/go/internal/cgo"

// Deprecated: use package github.com/jeffhajewski/latticedb/bindings/go/embedding.
type EmbeddingClient struct {
	raw *cgobridge.EmbeddingClient
}

// Deprecated: use package github.com/jeffhajewski/latticedb/bindings/go/embedding.
func HashEmbed(text string, dimensions uint16) ([]float32, error) {
	return cgobridge.HashEmbed(text, dimensions)
}

type NativeEmbedModelInfo struct {
	Dimensions uint32
	Backend    string
	Path       string
}

func NativeEmbed(text string, model string) ([]float32, error) {
	vec, err := cgobridge.LocalEmbed(text, model)
	return vec, wrapError(err)
}

func NativeEmbedBatch(texts []string, model string) ([][]float32, error) {
	vecs, err := cgobridge.LocalEmbedBatch(texts, model)
	return vecs, wrapError(err)
}

func NativeEmbedInfo(model string, pullIfMissing bool) (NativeEmbedModelInfo, error) {
	raw, err := cgobridge.LocalEmbedInfo(model, pullIfMissing)
	if err != nil {
		return NativeEmbedModelInfo{}, wrapError(err)
	}
	return NativeEmbedModelInfo{
		Dimensions: raw.Dimensions,
		Backend:    raw.Backend,
		Path:       raw.Path,
	}, nil
}

func NativeRerank(query string, docs []string, model string) ([]float32, error) {
	scores, err := cgobridge.LocalRerank(query, docs, model)
	return scores, wrapError(err)
}

// Deprecated: use package github.com/jeffhajewski/latticedb/bindings/go/embedding.
func NewEmbeddingClient(config EmbeddingConfig) (*EmbeddingClient, error) {
	raw, err := cgobridge.NewEmbeddingClient(cgobridge.EmbeddingConfig{
		Endpoint:  config.Endpoint,
		Model:     config.Model,
		APIFormat: cgobridge.EmbeddingAPIFormat(config.APIFormat),
		APIKey:    config.APIKey,
		TimeoutMS: config.TimeoutMS,
	})
	if err != nil {
		return nil, wrapError(err)
	}
	return &EmbeddingClient{raw: raw}, nil
}

func (client *EmbeddingClient) Embed(text string) ([]float32, error) {
	if client == nil || client.raw == nil {
		return nil, ErrEmbeddingClosed
	}
	vector, err := client.raw.Embed(text)
	return vector, wrapError(err)
}

func (client *EmbeddingClient) Close() error {
	if client == nil || client.raw == nil {
		return nil
	}
	err := wrapError(client.raw.Close())
	if err == nil {
		client.raw = nil
	}
	return err
}
