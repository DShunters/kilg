// Command gateway runs the OpenAI-compatible LLM gateway.
//
// @title LLM Gateway API
// @version 1.0
// @description OpenAI-compatible LLM Gateway with Kafka-backed durable execution
// @termsOfService http://swagger.io/terms/
//
// @contact.name API Support
// @contact.email support@example.com
//
// @license.name Apache 2.0
// @license.url http://www.apache.org/licenses/LICENSE-2.0.html
//
// @host REDACTED:8080
//
// @securityDefinitions.apikey BearerAuth
// @in header
// @name Authorization
// @description Type "Bearer" followed by a space and your API key.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/kafka-llm-gateway/gateway/internal/api"
	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/jobs"
	"github.com/kafka-llm-gateway/gateway/internal/kafka"
	"github.com/kafka-llm-gateway/gateway/internal/observability"
	"github.com/kafka-llm-gateway/gateway/internal/providermetrics"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
	"github.com/kafka-llm-gateway/gateway/internal/providers/embedding"
	"github.com/kafka-llm-gateway/gateway/internal/providers/heavy"
	"github.com/kafka-llm-gateway/gateway/internal/providers/litellm"
	"github.com/kafka-llm-gateway/gateway/internal/providers/ollama"
	"github.com/kafka-llm-gateway/gateway/internal/restart"
	"github.com/kafka-llm-gateway/gateway/internal/router"
	"github.com/kafka-llm-gateway/gateway/internal/streaming"
	"github.com/kafka-llm-gateway/gateway/internal/ui"
)

func main() {
	cfg := config.Load()
	// levelVar — управляемый уровень логирования: UI-настройки
	// (LOG_LEVEL) применяются hot без рестарта (AUD-37).
	log, logLevelVar := observability.NewLoggerVar(cfg.LogLevel)

	reg := prometheus.NewRegistry()
	metrics := observability.NewMetrics(reg)

	// AUD-39: состояние HA-кластера embeddings для hot-apply
	// (настройки меняются без рестарта).
	embedState := &embedHotState{
		mode:    cfg.EmbeddingMode,
		timeout: cfg.EmbeddingTimeout,
	}

	// AUD-37: административный UI (встроенный SPA + session-
	// авторизация). Инициализация до defer'ов — паттерн os.Exit
	// как у producer.
	var srvHolder *api.Server

	var scraper *providermetrics.Scraper

	// AUD-41: канал перезапуска — UI будит main, который
	// drain'ит запросы и делает syscall.Exec себя же.
	restartCh := make(chan struct{}, 1)

	uiSrv := initUIServer(
		cfg, log, logLevelVar, embedState, &srvHolder, &scraper,
		func() {
			if srvHolder != nil {
				srvHolder.SetDraining(true)
			}

			restartCh <- struct{}{}
		},
	)

	producer, err := kafka.NewProducerWithOptions(
		cfg.KafkaBrokers,
		kafka.ProducerOptions{
			Rewrite:         cfg.KafkaAddressRewrite,
			TLS:             kafkaTLS(cfg),
			MaxMessageBytes: cfg.KafkaMaxMessageBytes,
			RequestTimeout:  cfg.KafkaRequestTimeout,
		},
	)
	if err != nil {
		log.Error("kafka producer init failed", "err", err)
		os.Exit(1)
	}

	topics := kafka.Topics{
		Requests:  cfg.KafkaRequestTopic,
		Events:    cfg.KafkaEventsTopic,
		Completed: cfg.KafkaCompletedTopic,
		Failed:    cfg.KafkaFailedTopic,
		DLQ:       cfg.KafkaDLQTopic,
	}

	if cfg.KafkaAutoCreate {
		if err := ensureTopics(cfg, topics); err != nil {
			log.Warn("ensure topics failed (continuing)", "err", err)
		}
	}

	jm := jobs.NewManager(jobs.NewMemoryStore(cfg.JobsMaxStored))
	dispatch := streaming.NewDispatcher(cfg.BufferSize)
	replay := kafka.NewReplayReader(cfg.KafkaBrokers, cfg.KafkaEventsTopic)
	replay.SetRewrite(cfg.KafkaAddressRewrite)
	replay.SetTLS(kafkaTLS(cfg))
	replay.SetRequestTimeout(cfg.KafkaRequestTimeout)
	rt := router.New(cfg)

	provs := map[string]providers.Provider{
		"heavy":   heavy.New(cfg),
		"litellm": litellm.New(cfg),
		"ollama":  ollama.New(cfg),
	}

	srv := api.NewServer(cfg, producer, topics, rt, jm, dispatch, replay, metrics, log, provs)
	srv.SetMetricsHandler(newMetricsHandler(reg))

	// AUD-39: HA-кластер embeddings; при пустом
	// EMBEDDING_PROVIDERS кластер не создаётся (legacy-путь).
	setupEmbedCluster(srv, embedState, cfg, log)

	srvHolder = srv

	// AUD-37: UI-mount оборачивает API handler: /ui/api/* и
	// статика SPA — в UI, остальные пути — без изменений.
	handler := selectHandler(srv, uiSrv)

	httpServer := &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: handler,
		// ReadHeaderTimeout — защита от slowloris; IdleTimeout —
		// переиспользование/рециклинг idle keep-alive
		// соединений (audit утечек, AUD-37). WriteTimeout не
		// ставим: SSE-стримы живут долго.
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       90 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	eventConsumer := kafka.NewConsumer(
		cfg.KafkaBrokers, cfg.KafkaConsumerGroup,
		cfg.KafkaEventsTopic, cfg.KafkaConsumerStart,
	)
	eventConsumer.SetRewrite(cfg.KafkaAddressRewrite)
	eventConsumer.SetTLS(kafkaTLS(cfg))
	eventConsumer.SetMaxMessageBytes(cfg.KafkaMaxMessageBytes)
	eventConsumer.SetRequestTimeout(cfg.KafkaRequestTimeout)

	consumerDone := make(chan error, 1)
	go func() { consumerDone <- srv.RunEventConsumer(ctx, eventConsumer) }()

	// AUD-34: скрейпер метрик провайдеров (heavy/litellm/...):
	// фоновый опрос endpoints'ов и ре-экспозиция на registry
	// gateway с меткой provider. AUD-40: скрапер создаётся
	// при включённом провайдере-метрике даже без целей —
	// тогда цели можно включить горячо из настроек.
	if cfg.ProviderMetricsEnabled {
		scraper = providermetrics.New(providermetrics.Config{
			Targets:  cfg.ProviderMetricsTargets,
			Interval: cfg.ProviderMetricsInterval,
			Timeout:  cfg.ProviderMetricsTimeout,
			Log:      log,
		}, reg)

		go scraper.Run(ctx)

		if len(cfg.ProviderMetricsTargets) > 0 {
			log.Info(
				"provider metrics scraper started",
				"targets", len(cfg.ProviderMetricsTargets),
				"interval", cfg.ProviderMetricsInterval,
			)
		}
	}

	errCh := make(chan error, 1)

	go func() {
		log.Info("gateway listening", "addr", cfg.HTTPAddr)

		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	if awaitShutdown(
		ctx, restartCh, errCh, stop, httpServer, consumerDone,
		producer, log,
	) {
		restart.Exec(log, "gateway")
	}
}

// closer — минимальное множество методов *kafka.Producer,
// нужное graceful-остановке; подмена типа ради юнит-тестов
// без живого брокера (семантика не меняется).
type closer interface {
	Close() error
}

// awaitShutdown ждёт сигнал остановки/перезапуска и выполняет
// graceful-остановку (AUD-41). Возвращает true, если запрошен
// перезапуск (после вызова можно делать re-exec).
func awaitShutdown(
	ctx context.Context,
	restartCh <-chan struct{},
	errCh <-chan error,
	stop func(),
	httpServer *http.Server,
	consumerDone <-chan error,
	producer closer,
	log *slog.Logger,
) bool {
	restartRequested := false

	select {
	case <-ctx.Done():
	case <-restartCh:
		// AUD-41: перезапуск из UI — draining уже включён.
		restartRequested = true

		log.Info("gateway restart requested")
		stop()
	case err := <-errCh:
		log.Error("server error", "err", err)
	}

	gracefulStop(httpServer, consumerDone, producer, log)

	return restartRequested
}

// gracefulStop — единая последовательность остановки
// (AUD-41): listener закрыт, активные запросы дорабатываются
// (drain), consumer consumerDone, producer flush+close.
// sync.Once — перезапуск и SIGTERM не закрывают дважды.
func gracefulStop(
	httpServer *http.Server,
	consumerDone <-chan error,
	producer closer,
	log *slog.Logger,
) {
	var stopOnce sync.Once

	stopOnce.Do(func() {
		shutdownCtx, cancel := context.WithTimeout(
			context.Background(), 30*time.Second,
		)
		defer cancel()

		_ = httpServer.Shutdown(shutdownCtx)

		<-consumerDone

		_ = producer.Close()

		log.Info("gateway stopped")
	})
}

func ensureTopics(cfg config.Config, topics kafka.Topics) error {
	ctx := context.Background()

	if err := kafka.EnsureTopicsWithTLS(
		ctx,
		cfg.KafkaBrokers,
		topics,
		cfg.KafkaPartitions,
		cfg.KafkaReplication,
		cfg.KafkaAddressRewrite,
		kafkaTLS(cfg),
	); err != nil {
		return err
	}

	// Большие vision-запросы (AUD-29): дефолтных 1 MiB у топика
	// не хватает. Запас 1 MiB покрывает Kafka-конверт поверх тела.
	return kafka.EnsureTopicMaxBytes(
		ctx,
		cfg.KafkaBrokers,
		topics,
		cfg.KafkaMaxMessageBytes+1<<20,
		cfg.KafkaAddressRewrite,
		kafkaTLS(cfg),
	)
}

// kafkaTLS собирает TLS-конфигурацию Kafka из application config
// (AUD-25). Zero-value означает «TLS выключен» (обратная
// совместимость).
func kafkaTLS(cfg config.Config) kafka.TLSConfig {
	return kafka.TLSConfig{
		Enabled:            cfg.KafkaTLS,
		InsecureSkipVerify: cfg.KafkaTLSInsecure,
		CAFile:             cfg.KafkaTLSCAFile,
		ServerName:         cfg.KafkaTLSServerName,
	}
}

// applyMaxRequestBytes горячо обновляет лимит тела запроса
// (AUD-42).
func applyMaxRequestBytes(
	value string,
	srvHolder **api.Server,
) error {
	v, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return fmt.Errorf("MAX_REQUEST_BYTES: %w", err)
	}

	if *srvHolder != nil {
		(*srvHolder).SetMaxRequestBytes(v)
	}

	return nil
}

// makeApplyHot строит ApplyHot-колбэк для UI-настроек
// (AUD-37/AUD-39/AUD-40): cyclomatic-разгрузка initUIServer.
func makeApplyHot(
	logLevelVar *slog.LevelVar,
	embed *embedHotState,
	srvHolder **api.Server,
	scraperHolder **providermetrics.Scraper,
) func(string, string) error {
	inner := func(key string, value string) error {
		switch key {
		case "LOG_LEVEL":
			logLevelVar.Set(observability.ParseLevel(value))
			return nil
		case "MAX_REQUEST_BYTES":
			// AUD-42: лимит тела — горячо.
			return applyMaxRequestBytes(value, srvHolder)
		case "PROVIDER_METRICS_TARGETS":
			// AUD-40: цели скрапа меняются горячо.
			targets, _ := providermetrics.ParseTargets(value)

			if *scraperHolder != nil {
				(*scraperHolder).SetTargets(targets)
			}

			return nil
		case "EMBEDDING_MODE", "EMBEDDING_PROVIDERS",
			"EMBEDDING_TIMEOUT":
			cluster, err := embed.apply(key, value)
			if err != nil {
				return err
			}

			if *srvHolder != nil {
				(*srvHolder).SetEmbeddingCluster(cluster)
			}

			return nil
		default:
			return fmt.Errorf(
				"hot apply не поддерживается для %s", key,
			)
		}
	}

	// AUD-40: после горячего применения обновляем env
	// процесса — иначе GET /ui/api/settings и наследование
	// ключей читают устаревшее значение.
	return func(key string, value string) error {
		if err := inner(key, value); err != nil {
			return err
		}

		_ = os.Setenv(key, value)

		return nil
	}
}

// setupEmbedCluster собирает HA-кластер embeddings на старте
// и устанавливает его в сервер (AUD-39).
func setupEmbedCluster(
	srv *api.Server,
	embed *embedHotState,
	cfg config.Config,
	log *slog.Logger,
) {
	cluster, cerr := embed.apply(
		"EMBEDDING_PROVIDERS", cfg.EmbeddingProviders,
	)
	if cerr != nil {
		log.Warn("embedding cluster disabled", "err", cerr)
		return
	}

	if cluster != nil {
		srv.SetEmbeddingCluster(cluster)
	}
}

// embedHotState — состояние HA-кластера embeddings для
// hot-apply (AUD-39): режим, спецификации и таймаут живой
// конфигурации; apply пересобирает кластер по ключу.
type embedHotState struct {
	mu      sync.Mutex
	mode    string
	specs   []config.EmbeddingProviderSpec
	timeout time.Duration
}

// apply обновляет состояние по ключу и возвращает новый
// кластер (nil = кластер выключен, legacy-путь).
func (st *embedHotState) apply(
	key string,
	value string,
) (*embedding.Cluster, error) {
	st.mu.Lock()
	defer st.mu.Unlock()

	switch key {
	case "EMBEDDING_MODE":
		if !config.ValidEmbeddingMode(value) {
			return nil, fmt.Errorf(
				"EMBEDDING_MODE: неизвестный режим %q", value,
			)
		}

		st.mode = value
	case "EMBEDDING_PROVIDERS":
		specs, err := config.ParseEmbeddingProviders(value)
		if err != nil {
			return nil, err
		}

		st.specs = specs
	case "EMBEDDING_TIMEOUT":
		d, err := time.ParseDuration(value)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf(
				"EMBEDDING_TIMEOUT: %q", value,
			)
		}

		st.timeout = d
	default:
		return nil, fmt.Errorf("embed apply: ключ %s", key)
	}

	if len(st.specs) == 0 {
		return nil, nil
	}

	return embedding.New(st.specs, st.mode, st.timeout)
}

// initUIServer создаёт UI-сервер (AUD-37); при ошибке — os.Exit.
// Возвращает nil, если UI выключен (UI_ENABLED=false).
func initUIServer(
	cfg config.Config,
	log *slog.Logger,
	logLevelVar *slog.LevelVar,
	embed *embedHotState,
	srvHolder **api.Server,
	scraperHolder **providermetrics.Scraper,
	restartHook func(),
) *ui.Server {
	if !cfg.UIEnabled {
		return nil
	}

	uiSrv, uiErr := ui.New(ui.Config{
		EnvFile: cfg.EnvFile,
		// ApplyHot — hot-применение настроек к процессу
		// (AUD-37 Settings): LOG_LEVEL и HA-кластер
		// embeddings (AUD-39).
		// ApplyHot — hot-применение настроек к процессу
		// (AUD-37 Settings): LOG_LEVEL, HA-кластер embeddings
		// (AUD-39) и цели скрапа (AUD-40).
		Restart: restartHook,
		ApplyHot: makeApplyHot(
			logLevelVar, embed, srvHolder, scraperHolder,
		),
		Enabled:          cfg.UIEnabled,
		User:             cfg.UIAdminUser,
		Password:         cfg.UIAdminPassword,
		Secret:           []byte(cfg.UISessionSecret),
		TTL:              cfg.UISessionTTL,
		WorkerMetricsURL: cfg.UIWorkerMetricsURL,
		Kafka: ui.KafkaSettings{
			Brokers: cfg.KafkaBrokers,
			Topics: []string{
				cfg.KafkaRequestTopic,
				cfg.KafkaEventsTopic,
				cfg.KafkaCompletedTopic,
				cfg.KafkaFailedTopic,
				cfg.KafkaDLQTopic,
			},
			ConsumerGroup:   cfg.KafkaConsumerGroup,
			WorkerGroup:     cfg.KafkaWorkerGroup,
			ConsumerStart:   cfg.KafkaConsumerStart,
			AutoCreate:      cfg.KafkaAutoCreate,
			Partitions:      cfg.KafkaPartitions,
			Replication:     cfg.KafkaReplication,
			MaxMessageBytes: cfg.KafkaMaxMessageBytes,
			RequestTimeout:  cfg.KafkaRequestTimeout.String(),
			LagInterval:     cfg.KafkaLagInterval.String(),
			AddressRewrite:  cfg.KafkaAddressRewrite,
			TLS: ui.KafkaTLSSettings{
				Enabled:    cfg.KafkaTLS,
				Insecure:   cfg.KafkaTLSInsecure,
				CAFile:     cfg.KafkaTLSCAFile,
				ServerName: cfg.KafkaTLSServerName,
			},
			SASL: ui.KafkaSASLSettings{
				Enabled: false,
				Note: "SASL/ACL не настроен — доступ к топикам по " +
					"логину/паролю планируется (AUD-25)",
			},
		},
		Log: log,
	})
	if uiErr != nil {
		log.Error("ui init failed", "err", uiErr)
		os.Exit(1)
	}

	if cfg.UIAdminUser == "admin" && cfg.UIAdminPassword == "admin" {
		log.Warn(
			"ui: default credentials admin:admin — set " +
				"UI_ADMIN_USER/UI_ADMIN_PASSWORD in production",
		)
	}

	log.Info(
		"ui: admin interface enabled",
		"user", cfg.UIAdminUser,
		"path", "/",
	)

	return uiSrv
}

// selectHandler оборачивает API handler в UI-mount (AUD-37):
// UI-сессия также авторизует /metrics (extraAuth), Prometheus
// продолжает работать по API_KEYS.
func selectHandler(
	srv *api.Server,
	uiSrv *ui.Server,
) http.Handler {
	apiHandler := srv.Handler()

	if uiSrv == nil {
		return apiHandler
	}

	srv.SetExtraAuth(uiSrv.ValidateRequest)

	return uiSrv.Mount(apiHandler)
}

// newMetricsHandler builds the Prometheus handler for GET /metrics.
//
// @Summary Prometheus metrics
// @Description Метрики gateway (llm_requests_total и др.) и метрики провайдеров
// @Description (llamacpp:*, nvidia_gpu_* с меткой provider — AUD-34).
// @Description Endpoint: корневой путь /metrics (BasePath /v1 не применяется).
// @Description При заданных API_KEYS требуется Bearer-токен клиента (AUD-35); /health и /ready открыты.
// @Tags system, killg
// @Produce plain
// @Success 200 {string} string "Prometheus exposition format"
// @Security BearerAuth
// @Router /metrics [get].
func newMetricsHandler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
}
