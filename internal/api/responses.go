// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/jobs"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
	"github.com/kafka-llm-gateway/gateway/internal/router"
	"github.com/kafka-llm-gateway/gateway/internal/streaming"
)

// AUD-38 Phase 7: OpenAI Responses API (POST /v1/responses).
//
// Отдельный протокольный адаптер: собственный формат запроса/
// ответа (object "response") и семантические SSE-события
// (response.created, response.output_text.delta,
// response.completed и т.д.). Внутренне запрос конвертируется
// в chat-форму (protocol.ResponsesRequest.ToChatRequest) и
// обрабатывается существующим конвейером: direct-провайдеры —
// напрямую, heavy — через Kafka/Worker с тем же mapper-ем.

// handleResponses implements POST /v1/responses.
//
// @Summary Create a response
// @Description OpenAI Responses API adapter. Separate protocol:
// response object + semantic SSE events. Internally converted
// to chat format (AUD-38 Phase 7).
// @Tags responses, standard
// @Accept json
// @Produce json
// @Param request body protocol.ResponsesRequest true "Responses request"
// @Success 200 {object} protocol.ResponsesResponse
// @Failure 400 {object} protocol.APIErrorResponse
// @Failure 502 {object} protocol.APIErrorResponse
// @Security BearerAuth
// @Router /v1/responses [post].
func (s *Server) handleResponses(
	w http.ResponseWriter,
	r *http.Request,
) {
	var req protocol.ResponsesRequest

	if !s.decodeRequestBody(w, r, &req) {
		return
	}

	if body := protocol.ValidateResponsesRequest(&req); body != nil {
		writeAPIError(w, http.StatusBadRequest, *body)
		return
	}

	chatReq, err := req.ToChatRequest()
	if err != nil {
		writeJSONErrorParam(
			w, http.StatusBadRequest,
			"invalid input: "+err.Error(), "input",
		)

		return
	}

	// Passthrough неизвестных полей (Extra) в chat-форму.
	if len(req.Extra) > 0 {
		chatReq.Extra = req.Extra
	}

	rawBody, err := json.Marshal(chatReq)
	if err != nil {
		writeJSONError(
			w, http.StatusInternalServerError,
			"marshal request: "+err.Error(),
		)

		return
	}

	requestID := NewULID()
	route := s.routeRequest(*chatReq, requestID)

	if route.Async {
		s.respondResponsesAsync(
			w, r, requestID, route, rawBody, req.Stream,
		)

		return
	}

	s.respondResponsesDirect(
		w, r, requestID, route, req.Stream, rawBody,
	)
}

// respondResponsesDirect обрабатывает responses-запрос на
// direct-провайдере (litellm/ollama).
func (s *Server) respondResponsesDirect(
	w http.ResponseWriter,
	r *http.Request,
	requestID string,
	route router.Route,
	stream bool,
	rawBody []byte,
) {
	prov, ok := s.providers[route.Provider]
	if !ok {
		writeJSONError(
			w, http.StatusBadGateway,
			"provider not configured: "+route.Provider,
		)

		return
	}

	s.jobs.Ensure(requestID, route.Provider, route.Model)
	s.jobs.Update(
		requestID,
		func(j *jobs.Job) {
			j.Status = protocol.StatusRunning
		},
	)

	s.metrics.RequestsTotal.
		WithLabelValues(route.Provider, "started").
		Inc()

	pReq := &providers.ChatRequest{
		Model:  route.Model,
		Stream: stream,
		Extra:  rawBody,
	}

	events := make(chan providers.ProviderEvent, 64)
	done := make(chan error, 1)

	go func() {
		done <- prov.Complete(r.Context(), pReq, events)
	}()

	mapper := newResponsesMapper()

	if stream {
		s.streamResponsesEvents(
			w, r, requestID, route.Provider,
			providerEventSource(events), mapper,
		)
	} else {
		s.collectResponses(
			w, r, requestID, route.Provider,
			providerEventSource(events), mapper, done,
		)
	}
}

// respondResponsesAsync обрабатывает responses-запрос на
// heavy-маршруте через Kafka/Worker (dispatcher).
func (s *Server) respondResponsesAsync(
	w http.ResponseWriter,
	r *http.Request,
	requestID string,
	route router.Route,
	rawBody []byte,
	isStream bool,
) {
	stream := s.dispatch.Register(requestID)

	flusher, ok := w.(http.Flusher)
	if !ok {
		s.dispatch.Unregister(requestID)

		writeJSONError(
			w, http.StatusInternalServerError,
			"streaming unsupported",
		)

		return
	}

	if err := s.enqueue(
		r.Context(), requestID, route, rawBody, keyOf(r),
	); err != nil {
		s.dispatch.Unregister(requestID)

		writeJSONError(
			w, http.StatusServiceUnavailable,
			"failed to enqueue: "+err.Error(),
		)

		return
	}

	defer s.dispatch.Unregister(requestID)

	mapper := newResponsesMapper()
	usageSink := new(json.RawMessage)
	source := dispatcherEventSource(stream, usageSink)

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	s.consumeResponses(
		w, r, requestID, route.Provider,
		ctx, source, mapper, flusher, isStream,
		usageSink,
	)
}

// eventSource — источник chat-SSE чанков (провайдер или
// dispatcher).
type eventSource func(
	ctx context.Context,
	emit func(raw string) bool,
) error

// providerEventSource адаптирует канал провайдера.
func providerEventSource(
	events <-chan providers.ProviderEvent,
) eventSource {
	return func(
		_ context.Context,
		emit func(raw string) bool,
	) error {
		var lastErr error

		for ev := range events {
			switch ev.Type {
			case providers.EventRawSSE:
				if !emit(ev.Raw) {
					lastErr = context.Canceled
				}
			case providers.EventError:
				lastErr = ev.Err
			}
		}

		return lastErr
	}
}

// dispatcherEventSource адаптирует Kafka-dispatcher;
// usageSink получает usage из терминального Completed-события
// (async-путь: usage не приходит в SSE-чанках).
func dispatcherEventSource(
	stream *streaming.Stream,
	usageSink *json.RawMessage,
) eventSource {
	return func(
		ctx context.Context,
		emit func(raw string) bool,
	) error {
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()

			case ev, ok := <-stream.Ch:
				if !ok {
					return nil
				}

				if ev.Type != protocol.TypeRawSSE {
					captureCompletedUsage(ev, usageSink)

					if isTerminal(ev.Type) {
						return nil
					}

					continue
				}

				var p protocol.RawSSEPayload
				if json.Unmarshal(ev.Payload, &p) != nil {
					continue
				}

				if !emit(p.Data) {
					return context.Canceled
				}
			}
		}
	}
}

// applyAsyncUsage — usage из Completed-события, если чанки
// его не принесли (non-stream heavy).
func applyAsyncUsage(
	mapper *responsesMapper,
	usageSink *json.RawMessage,
) {
	if usageSink != nil &&
		len(*usageSink) > 0 &&
		len(mapper.acc.usage) == 0 {
		mapper.acc.usage = *usageSink
	}
}

// captureCompletedUsage извлекает usage из терминального
// Completed-события в usageSink (async-путь).
func captureCompletedUsage(
	ev protocol.Event,
	usageSink *json.RawMessage,
) {
	if ev.Type != protocol.TypeCompleted || usageSink == nil {
		return
	}

	var p protocol.CompletedPayload

	if json.Unmarshal(ev.Payload, &p) == nil &&
		len(p.Usage) > 0 {
		*usageSink = p.Usage
	}
}

// streamResponsesEvents — SSE-режим responses API (direct).
func (s *Server) streamResponsesEvents(
	w http.ResponseWriter,
	r *http.Request,
	requestID string,
	providerName string,
	source eventSource,
	mapper *responsesMapper,
) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSONError(
			w, http.StatusInternalServerError,
			"streaming unsupported",
		)

		return
	}

	streaming.SSEHeaders(w)
	w.WriteHeader(http.StatusOK)

	// response.created — первое событие потока.
	created := mapper.begin()
	writeResponsesEvent(w, flusher, created)

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	err := source(ctx, func(raw string) bool {
		mapper.absorb(raw)

		for _, ev := range mapper.takeEvents() {
			writeResponsesEvent(w, flusher, ev)
		}

		flusher.Flush()

		return true
	})

	if err != nil && !errorsIs(err, context.Canceled) {
		s.metrics.RequestsFailed.
			WithLabelValues(providerName).
			Inc()

		s.markJobFailed(requestID, err)

		writeResponsesEvent(w, flusher, mapper.fail(err))
		flusher.Flush()

		return
	}

	s.markJobCompleted(requestID)

	for _, ev := range mapper.finish() {
		writeResponsesEvent(w, flusher, ev)
	}

	flusher.Flush()
}

// collectResponses — non-stream режим responses API (direct).
func (s *Server) collectResponses(
	w http.ResponseWriter,
	r *http.Request,
	requestID string,
	providerName string,
	source eventSource,
	mapper *responsesMapper,
	done chan error,
) {
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	err := source(ctx, func(raw string) bool {
		mapper.absorb(raw)
		return true
	})

	if provErr := <-done; provErr != nil {
		err = provErr
	}

	if err != nil && !errorsIs(err, context.Canceled) {
		s.metrics.RequestsFailed.
			WithLabelValues(providerName).
			Inc()

		s.markJobFailed(requestID, err)
		writeProviderError(w, err)

		return
	}

	s.markJobCompleted(requestID)
	writeJSON(w, http.StatusOK, mapper.result())
}

// consumeResponses — общий consumer для async-пути (stream
// и non-stream; non-stream копит события и отдаёт JSON).
func (s *Server) consumeResponses(
	w http.ResponseWriter,
	r *http.Request,
	requestID string,
	providerName string,
	ctx context.Context,
	source eventSource,
	mapper *responsesMapper,
	flusher http.Flusher,
	stream bool,
	usageSink *json.RawMessage,
) {
	if stream {
		streaming.SSEHeaders(w)
		w.WriteHeader(http.StatusOK)
		writeResponsesEvent(w, flusher, mapper.begin())
	}

	err := source(ctx, func(raw string) bool {
		mapper.absorb(raw)

		if stream {
			for _, ev := range mapper.takeEvents() {
				writeResponsesEvent(w, flusher, ev)
			}

			flusher.Flush()
		}

		return true
	})

	if err != nil && !errorsIs(err, context.Canceled) {
		s.metrics.RequestsFailed.
			WithLabelValues(providerName).
			Inc()

		if stream {
			writeResponsesEvent(w, flusher, mapper.fail(err))
			flusher.Flush()
		} else {
			writeProviderError(w, err)
		}

		return
	}

	applyAsyncUsage(mapper, usageSink)

	if stream {
		for _, ev := range mapper.finish() {
			writeResponsesEvent(w, flusher, ev)
		}

		flusher.Flush()

		return
	}

	writeJSON(w, http.StatusOK, mapper.result())
}

// markJobFailed / markJobCompleted — статусы job для
// consistency с jobs API.
func (s *Server) markJobFailed(
	requestID string,
	err error,
) {
	s.jobs.Update(
		requestID,
		func(j *jobs.Job) {
			j.Status = protocol.StatusFailed
			j.Error = err.Error()
			stampCompleted(j)
		},
	)
}

func (s *Server) markJobCompleted(
	requestID string,
) {
	s.jobs.Update(
		requestID,
		func(j *jobs.Job) {
			if j.Status == protocol.StatusRunning {
				j.Status = protocol.StatusCompleted
				stampCompleted(j)
			}
		},
	)
}

// Типы output-элементов, роли и статусы responses API.
const (
	respTypeMessage      = "message"
	respTypeFunctionCall = "function_call"
	respTypeOutputText   = "output_text"
	respRoleAssistant    = "assistant"
	respStatusCompleted  = "completed"
	respStatusInProgress = "in_progress"
	respStatusFailed     = "failed"
)

// writeResponsesEvent — SSE-запись semantic-события:
//
//	event: <type>
//	data: <json>
func writeResponsesEvent(
	w http.ResponseWriter,
	flusher http.Flusher,
	ev protocol.ResponsesStreamEvent,
) {
	var buf strings.Builder
	buf.WriteString("event: ")
	buf.WriteString(ev.Type)
	buf.WriteString("\ndata: ")

	data, err := json.Marshal(ev)
	if err != nil {
		return
	}

	buf.Write(data)
	buf.WriteString("\n\n")

	_, _ = io.WriteString(w, buf.String())

	flusher.Flush()
}

// errorsIs — обёртка errors.Is (без лишнего импорта в файле).
func errorsIs(err, target error) bool {
	return errors.Is(err, target)
}

// responsesMapper — состояние конвертации chat-чанков в
// responses-события и финальный response-объект.
type responsesMapper struct {
	responseID string
	created    int64
	acc        *completionAcc

	textStarted  bool
	emittedTools map[int]bool
	finishReason string
	pending      []protocol.ResponsesStreamEvent
}

func newResponsesMapper() *responsesMapper {
	return &responsesMapper{
		responseID:   "resp_" + NewULID(),
		created:      time.Now().Unix(),
		acc:          &completionAcc{},
		emittedTools: map[int]bool{},
	}
}

// begin — событие response.created.
func (m *responsesMapper) begin() protocol.ResponsesStreamEvent {
	resp := m.buildResponse(respStatusInProgress)

	return protocol.ResponsesStreamEvent{
		Type:     "response.created",
		Response: &resp,
	}
}

// absorb обрабатывает один chat-чанк; события кладутся во
// внутреннюю очередь (takeEvents) — это позволяет
// non-stream-пути не терять события и stream-пути выводить
// их в порядке порождения.
func (m *responsesMapper) absorb(raw string) {
	m.acc.absorb(raw)

	var obj map[string]json.RawMessage
	if json.Unmarshal([]byte(raw), &obj) != nil {
		return
	}

	var choices []struct {
		Delta struct {
			Content   json.RawMessage     `json:"content"`
			ToolCalls []protocol.ToolCall `json:"tool_calls"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	}

	if json.Unmarshal(obj["choices"], &choices) != nil ||
		len(choices) == 0 {
		return
	}

	ch := choices[0]

	if text := rawMessageText(ch.Delta.Content); text != "" {
		m.pending = append(
			m.pending, m.textDeltaEvents(text)...,
		)
	}

	m.pending = append(
		m.pending, m.toolCallEvents(ch.Delta.ToolCalls)...,
	)

	if ch.FinishReason != nil && *ch.FinishReason != "" {
		m.finishReason = *ch.FinishReason
	}
}

// takeEvents возвращает накопленные события и очищает
// очередь.
func (m *responsesMapper) takeEvents() []protocol.ResponsesStreamEvent {
	out := m.pending
	m.pending = nil

	return out
}

// textDeltaEvents — события текстового дельта (с ленивым
// creation message-item при первом тексте).
func (m *responsesMapper) textDeltaEvents(
	text string,
) []protocol.ResponsesStreamEvent {
	var events []protocol.ResponsesStreamEvent

	if !m.textStarted {
		m.textStarted = true

		events = append(events,
			protocol.ResponsesStreamEvent{
				Type:        "response.output_item.added",
				ItemID:      m.responseID + "-msg",
				OutputIndex: 0,
				Item: &protocol.ResponseOutputItem{
					Type:   respTypeMessage,
					ID:     m.responseID + "-msg",
					Role:   respRoleAssistant,
					Status: respStatusInProgress,
				},
			},
			protocol.ResponsesStreamEvent{
				Type:         "response.content_part.added",
				ItemID:       m.responseID + "-msg",
				OutputIndex:  0,
				ContentIndex: 0,
				Part: &protocol.ResponseContentPart{
					Type: respTypeOutputText,
					Text: "",
				},
			},
		)
	}

	events = append(events, protocol.ResponsesStreamEvent{
		Type:         "response.output_text.delta",
		ItemID:       m.responseID + "-msg",
		OutputIndex:  0,
		ContentIndex: 0,
		Delta:        text,
	})

	return events
}

// toolCallEvents — события function_call items. Merge
// tool_call deltas выполняет completionAcc (по index);
// маппер эмитит added при появлении нового index и
// arguments.delta для фрагментов.
func (m *responsesMapper) toolCallEvents(
	calls []protocol.ToolCall,
) []protocol.ResponsesStreamEvent {
	var events []protocol.ResponsesStreamEvent

	for _, call := range calls {
		idx := call.Index

		if !m.emittedTools[idx] {
			m.emittedTools[idx] = true

			// Имя и id могут прийти не в первом фрагменте
			// (OpenAI шлёт id+name в первом, аргументы —
			// дальше); берём из уже смерженного агрегата.
			merged := m.acc.toolCalls

			var name, callID string
			if idx < len(merged) {
				name = merged[idx].Function.Name
				callID = merged[idx].ID
			}

			item := protocol.ResponseOutputItem{
				Type:   respTypeFunctionCall,
				ID:     "fc_" + callID,
				CallID: callID,
				Name:   name,
				Status: respStatusInProgress,
			}

			events = append(events,
				protocol.ResponsesStreamEvent{
					Type:        "response.output_item.added",
					ItemID:      item.ID,
					OutputIndex: m.outputIndexForItem(idx),
					Item:        &item,
				},
			)
		}

		if call.Function.Arguments != "" {
			events = append(events,
				protocol.ResponsesStreamEvent{
					Type:        "response.function_call_arguments.delta",
					ItemID:      "fc_" + m.toolCallID(idx),
					OutputIndex: m.outputIndexForItem(idx),
					Delta:       call.Function.Arguments,
				},
			)
		}
	}

	return events
}

// toolCallID — id смерженного tool_call по index.
func (m *responsesMapper) toolCallID(idx int) string {
	if idx < len(m.acc.toolCalls) {
		return m.acc.toolCalls[idx].ID
	}

	return ""
}

// outputIndexForItem — output_index message=0, function_call
// = 1+i.
func (m *responsesMapper) outputIndexForItem(
	toolIdx int,
) int {
	return 1 + toolIdx
}

// finish — терминальные события (done + completed).
func (m *responsesMapper) finish() []protocol.ResponsesStreamEvent {
	var events []protocol.ResponsesStreamEvent

	if m.textStarted {
		text := m.acc.content.String()

		events = append(events,
			protocol.ResponsesStreamEvent{
				Type:         "response.output_text.done",
				ItemID:       m.responseID + "-msg",
				OutputIndex:  0,
				ContentIndex: 0,
				Text:         text,
			},
			protocol.ResponsesStreamEvent{
				Type:         "response.content_part.done",
				ItemID:       m.responseID + "-msg",
				OutputIndex:  0,
				ContentIndex: 0,
				Part: &protocol.ResponseContentPart{
					Type: respTypeOutputText,
					Text: text,
				},
			},
			protocol.ResponsesStreamEvent{
				Type:        "response.output_item.done",
				ItemID:      m.responseID + "-msg",
				OutputIndex: 0,
				Item: &protocol.ResponseOutputItem{
					Type:   respTypeMessage,
					ID:     m.responseID + "-msg",
					Role:   respRoleAssistant,
					Status: respStatusCompleted,
					Content: []protocol.ResponseContentPart{
						{Type: respTypeOutputText, Text: text},
					},
				},
			},
		)
	}

	for i, call := range m.acc.toolCalls {
		idx := m.outputIndexForItem(i)

		events = append(events,
			protocol.ResponsesStreamEvent{
				Type:        "response.output_item.done",
				ItemID:      "fc_" + call.ID,
				OutputIndex: idx,
				Item: &protocol.ResponseOutputItem{
					Type:      respTypeFunctionCall,
					ID:        "fc_" + call.ID,
					CallID:    call.ID,
					Name:      call.Function.Name,
					Arguments: call.Function.Arguments,
					Status:    respStatusCompleted,
				},
			},
		)
	}

	resp := m.buildResponse(respStatusCompleted)

	events = append(events, protocol.ResponsesStreamEvent{
		Type:     "response.completed",
		Response: &resp,
	})

	return events
}

// fail — событие response.failed.
func (m *responsesMapper) fail(
	err error,
) protocol.ResponsesStreamEvent {
	resp := m.buildResponse(respStatusFailed)
	resp.Error = protocol.NewErrorBody(
		err.Error(), protocol.ErrTypeUpstream,
	)

	return protocol.ResponsesStreamEvent{
		Type:     "response.failed",
		Response: &resp,
	}
}

// result — финальный response-объект (non-stream).
func (m *responsesMapper) result() protocol.ResponsesResponse {
	return m.buildResponse(respStatusCompleted)
}

// buildResponse собирает response-объект из накопленных
// данных.
func (m *responsesMapper) buildResponse(
	status string,
) protocol.ResponsesResponse {
	resp := protocol.ResponsesResponse{
		ID:        m.responseID,
		Object:    "response",
		CreatedAt: m.created,
		Status:    status,
		Model:     m.acc.model,
	}

	if m.acc.content.Len() > 0 {
		resp.Output = append(resp.Output,
			protocol.ResponseOutputItem{
				Type:   respTypeMessage,
				ID:     m.responseID + "-msg",
				Role:   respRoleAssistant,
				Status: respStatusCompleted,
				Content: []protocol.ResponseContentPart{
					{
						Type: respTypeOutputText,
						Text: m.acc.content.String(),
					},
				},
			},
		)
	}

	for _, call := range m.acc.toolCalls {
		resp.Output = append(resp.Output,
			protocol.ResponseOutputItem{
				Type:      respTypeFunctionCall,
				ID:        "fc_" + call.ID,
				CallID:    call.ID,
				Name:      call.Function.Name,
				Arguments: call.Function.Arguments,
				Status:    respStatusCompleted,
			},
		)
	}

	resp.Usage = convertChatUsage(m.acc.usage)

	return resp
}

// convertChatUsage — chat usage → responses usage.
func convertChatUsage(
	raw json.RawMessage,
) *protocol.ResponsesUsage {
	if len(raw) == 0 {
		return nil
	}

	var u struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		TotalTokens      int `json:"total_tokens"`
	}

	if json.Unmarshal(raw, &u) != nil {
		return nil
	}

	if u.PromptTokens == 0 && u.CompletionTokens == 0 &&
		u.TotalTokens == 0 {
		return nil
	}

	return &protocol.ResponsesUsage{
		InputTokens:  u.PromptTokens,
		OutputTokens: u.CompletionTokens,
		TotalTokens:  u.TotalTokens,
	}
}

// rawMessageText — текст из delta.content (строка или parts).
func rawMessageText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}

	var str string
	if json.Unmarshal(raw, &str) == nil {
		return str
	}

	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}

	if json.Unmarshal(raw, &parts) != nil {
		return ""
	}

	var result strings.Builder

	for _, p := range parts {
		if p.Type == respTypeOutputText || p.Type == "text" {
			result.WriteString(p.Text)
		}
	}

	return result.String()
}
