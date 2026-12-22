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
// @BasePath /v1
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
	"github.com/kafka-llm-gateway/gateway/internal/providers/heavy"
	"github.com/kafka-llm-gateway/gateway/internal/providers/litellm"
	"github.com/kafka-llm-gateway/gateway/internal/providers/ollama"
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

	// AUD-37: административный UI (встроенный SPA + session-
	// авторизация). Инициализация до defer'ов — паттерн os.Exit
	// как у producer.
	uiSrv := initUIServer(cfg, log, logLevelVar)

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
	defer producer.Close()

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

	eventConsumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaConsumerGroup, cfg.KafkaEventsTopic, cfg.KafkaConsumerStart)
	eventConsumer.SetRewrite(cfg.KafkaAddressRewrite)
	eventConsumer.SetTLS(kafkaTLS(cfg))
	eventConsumer.SetMaxMessageBytes(cfg.KafkaMaxMessageBytes)
	eventConsumer.SetRequestTimeout(cfg.KafkaRequestTimeout)
	consumerDone := make(chan error, 1)
	go func() { consumerDone <- srv.RunEventConsumer(ctx, eventConsumer) }()

	// AUD-34: скрейпер метрик провайдеров (heavy/litellm/...):
	// фоновый опрос endpoints'ов и ре-экспозиция на registry
	// gateway с меткой provider.
	if cfg.ProviderMetricsEnabled && len(cfg.ProviderMetricsTargets) > 0 {
		providerScraper := providermetrics.New(providermetrics.Config{
			Targets:  cfg.ProviderMetricsTargets,
			Interval: cfg.ProviderMetricsInterval,
			Timeout:  cfg.ProviderMetricsTimeout,
			Log:      log,
		}, reg)

		go providerScraper.Run(ctx)

		log.Info(
			"provider metrics scraper started",
			"targets", len(cfg.ProviderMetricsTargets),
			"interval", cfg.ProviderMetricsInterval,
		)
	}

	errCh := make(chan error, 1)
	go func() {
		log.Info("gateway listening", "addr", cfg.HTTPAddr)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		log.Info("shutdown signal received")
	case err := <-errCh:
		log.Error("server error", "err", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
	<-consumerDone
	log.Info("gateway stopped")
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

// initUIServer создаёт UI-сервер (AUD-37); при ошибке — os.Exit.
// Возвращает nil, если UI выключен (UI_ENABLED=false).
func initUIServer(
	cfg config.Config,
	log *slog.Logger,
	logLevelVar *slog.LevelVar,
) *ui.Server {
	if !cfg.UIEnabled {
		return nil
	}

	uiSrv, uiErr := ui.New(ui.Config{
		EnvFile: cfg.EnvFile,
		// ApplyHot — hot-применение настроек к процессу
		// (AUD-37 Settings). Пока hot-поле одно: LOG_LEVEL.
		ApplyHot: func(key, value string) error {
			if key != "LOG_LEVEL" {
				return fmt.Errorf("hot apply не поддерживается для %s", key)
			}
			logLevelVar.Set(observability.ParseLevel(value))
			return nil
		},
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
// @Tags system
// @Produce plain
// @Success 200 {string} string "Prometheus exposition format"
// @Security BearerAuth
// @Router /metrics [get]
func newMetricsHandler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
}
