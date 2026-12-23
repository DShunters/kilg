// SPDX-License-Identifier: Apache-2.0

package embedding

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
)

// ErrNoProviderForModel — для модели эмбеддингов не найдено
// ни одного провайдера кластера (handler мапит в 404).
var ErrNoProviderForModel = errors.New(
	"no embedding provider for model",
)

// Cluster — HA-кластер embedding-провайдеров (AUD-39).
//
// Режимы:
//   - reliability: цепочка failover, первый успех;
//   - parallel: шардинг input по совместимым провайдерам,
//     мердж по индексам, fallback упавшего шарда;
//   - quality: строгий одиночный primary (первый в списке).
type Cluster struct {
	mode      string
	timeout   time.Duration
	specs     []config.EmbeddingProviderSpec
	providers []Provider
}

// New строит кластер по спецификациям; пустой список =
// кластер не настроен (legacy-путь ollama на стороне API).
func New(
	specs []config.EmbeddingProviderSpec,
	mode string,
	timeout time.Duration,
) (*Cluster, error) {
	if len(specs) == 0 {
		return nil, errors.New("embedding: пустой кластер")
	}

	if !config.ValidEmbeddingMode(mode) {
		return nil, fmt.Errorf(
			"embedding: неизвестный режим %q", mode,
		)
	}

	if timeout <= 0 {
		timeout = time.Duration(
			config.DefaultEmbeddingTimeout,
		) * time.Second
	}

	providers := make([]Provider, len(specs))

	for i, spec := range specs {
		providers[i] = NewProvider(spec)
	}

	return &Cluster{
		mode:      mode,
		timeout:   timeout,
		specs:     specs,
		providers: providers,
	}, nil
}

// Mode возвращает режим кластера (для метрик/тестов).
func (c *Cluster) Mode() string { return c.mode }

// Embed выполняет запрос embeddings по режиму кластера.
func (c *Cluster) Embed(
	ctx context.Context,
	req *protocol.EmbeddingsRequest,
) (*protocol.EmbeddingsResponse, error) {
	inputs, err := req.Inputs()
	if err != nil {
		return nil, err
	}

	cands := c.candidates(req.Model)
	if len(cands) == 0 {
		return nil, fmt.Errorf(
			"%w: %s", ErrNoProviderForModel, req.Model,
		)
	}

	res, err := c.dispatch(ctx, req, inputs, cands)
	if err != nil {
		return nil, err
	}

	return buildResponse(req, res)
}

// candidates — индексы провайдеров, обслуживающих модель
// (точное совпадение с учётом регистра моделей).
func (c *Cluster) candidates(model string) []int {
	var out []int

	for i, spec := range c.specs {
		for _, m := range spec.Models {
			if strings.EqualFold(m, model) {
				out = append(out, i)
				break
			}
		}
	}

	return out
}

// dispatch маршрутизирует запрос по режиму кластера.
func (c *Cluster) dispatch(
	ctx context.Context,
	req *protocol.EmbeddingsRequest,
	inputs []string,
	cands []int,
) (Result, error) {
	switch c.mode {
	case config.EmbeddingModeQuality:
		return c.attempt(ctx, req, inputs, cands[0])
	case config.EmbeddingModeParallel:
		if len(cands) < 2 {
			return c.attempt(ctx, req, inputs, cands[0])
		}

		return c.parallel(ctx, req, inputs, cands)
	default:
		return c.failover(ctx, req, inputs, cands)
	}
}

// failover — reliability: первый успех из цепочки.
func (c *Cluster) failover(
	ctx context.Context,
	req *protocol.EmbeddingsRequest,
	inputs []string,
	cands []int,
) (Result, error) {
	var errs []string

	for _, idx := range cands {
		res, err := c.attempt(ctx, req, inputs, idx)
		if err == nil {
			return res, nil
		}

		errs = append(
			errs,
			fmt.Sprintf("%s: %v", c.specs[idx].Name, err),
		)
	}

	return Result{}, fmt.Errorf(
		"all embedding providers failed: %s",
		strings.Join(errs, "; "),
	)
}

// shardResult — результат одного шарда.
type shardResult struct {
	res Result
	err error
}

// parallel — шардинг input по провайдерам с мерджем по
// индексам; упавший шард повторяется на следующем
// совместимом провайдере (fallback).
func (c *Cluster) parallel(
	ctx context.Context,
	req *protocol.EmbeddingsRequest,
	inputs []string,
	cands []int,
) (Result, error) {
	shards := shardInputs(inputs, len(cands))

	results := make([]shardResult, len(shards))

	var wg sync.WaitGroup

	for i := range shards {
		wg.Add(1)

		// Домашний провайдер шарда i — cands[i]; при
		// ошибке — ротация цепочки (fallback шарда).
		chain := rotateCandidates(cands, i)

		go func(idx int, chain []int) {
			defer wg.Done()

			results[idx].res, results[idx].err =
				c.shardWithFallback(ctx, req, shards[idx], chain)
		}(i, chain)
	}

	wg.Wait()

	return mergeShards(results, len(inputs), len(cands))
}

// shardWithFallback — попытка шарда на своём провайдере,
// при ошибке — цепочка остальных кандидатов.
func (c *Cluster) shardWithFallback(
	ctx context.Context,
	req *protocol.EmbeddingsRequest,
	inputs []string,
	cands []int,
) (Result, error) {
	var lastErr error

	for _, idx := range cands {
		res, err := c.attempt(ctx, req, inputs, idx)
		if err == nil {
			return res, nil
		}

		lastErr = err
	}

	return Result{}, lastErr
}

// attempt — одна попытка запроса с таймаутом провайдера.
func (c *Cluster) attempt(
	ctx context.Context,
	req *protocol.EmbeddingsRequest,
	inputs []string,
	provIdx int,
) (Result, error) {
	timeout := c.timeout

	if sec := c.specs[provIdx].TimeoutSec; sec > 0 {
		timeout = time.Duration(sec) * time.Second
	}

	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	return c.providers[provIdx].Embed(
		attemptCtx, req, inputs,
	)
}

// mergeShards — склейка шардов в общий результат по
// индексам input (контигуальные части по k провайдерам);
// usage суммируется; любой упавший шард роняет запрос
// (после fallback цепочки).
func mergeShards(
	results []shardResult,
	total int,
	parts int,
) (Result, error) {
	vectors := make([][]float64, total)
	seen := make([]bool, total)

	merged := Result{}

	var errs []string

	for i, r := range results {
		if r.err != nil {
			errs = append(
				errs,
				fmt.Sprintf("shard %d: %v", i, r.err),
			)

			continue
		}

		merged.PromptTokens += r.res.PromptTokens
		merged.TotalTokens += r.res.TotalTokens

		if merged.Model == "" {
			merged.Model = r.res.Model
		}

		offset := i * total / parts

		for j, vec := range r.res.Vectors {
			pos := offset + j
			if pos < 0 || pos >= total {
				continue
			}

			vectors[pos] = vec
			seen[pos] = true
		}
	}

	if len(errs) > 0 {
		return Result{}, fmt.Errorf(
			"parallel embedding failed: %s",
			strings.Join(errs, "; "),
		)
	}

	for i := range seen {
		if !seen[i] {
			return Result{}, fmt.Errorf(
				"parallel embedding: gap at index %d", i,
			)
		}
	}

	merged.Vectors = vectors

	return merged, nil
}

// rotateCandidates — цепочка кандидатов с домашним
// провайдером offset: [cands[offset], cands[offset+1], ...]
// по кругу.
func rotateCandidates(cands []int, offset int) []int {
	if len(cands) == 0 {
		return nil
	}

	out := make([]int, 0, len(cands))

	for i := range cands {
		out = append(out, cands[(offset+i)%len(cands)])
	}

	return out
}

// shardInputs режет inputs на k контигуальных частей.
func shardInputs(inputs []string, k int) [][]string {
	shards := make([][]string, k)

	n := len(inputs)

	for i := 0; i < k; i++ {
		lo := i * n / k
		hi := (i + 1) * n / k
		shards[i] = inputs[lo:hi]
	}

	return shards
}

// buildResponse — нормализованный результат в протокольный
// ответ (encoding_format / dimensions / usage).
func buildResponse(
	req *protocol.EmbeddingsRequest,
	res Result,
) (*protocol.EmbeddingsResponse, error) {
	vectors := res.Vectors

	if req.Dimensions != nil {
		vectors = protocol.TruncateVectors(
			vectors, *req.Dimensions,
		)
	}

	data := make([]protocol.EmbeddingData, len(vectors))

	for i, vec := range vectors {
		encoded, err := protocol.EncodeVector(
			vec, req.EncodingFormat,
		)
		if err != nil {
			return nil, err
		}

		data[i] = protocol.EmbeddingData{
			Object:    "embedding",
			Index:     i,
			Embedding: encoded,
		}
	}

	return &protocol.EmbeddingsResponse{
		Object: "list",
		Data:   data,
		Model:  res.Model,
		Usage: &protocol.EmbeddingsUsage{
			PromptTokens: res.PromptTokens,
			TotalTokens:  res.TotalTokens,
		},
	}, nil
}
