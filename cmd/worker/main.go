// Command worker runs the heavy LLM worker.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/kafka"
	"github.com/kafka-llm-gateway/gateway/internal/observability"
	"github.com/kafka-llm-gateway/gateway/internal/providers/heavy"
	"github.com/kafka-llm-gateway/gateway/internal/worker"

	"sync/atomic"

	"github.com/kafka-llm-gateway/gateway/internal/restart"
)

func main() {
	cfg := config.Load()

	log := observability.NewLogger(
		cfg.LogLevel,
	)

	reg := prometheus.NewRegistry()
	metrics := observability.NewMetrics(reg)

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
		log.Error(
			"kafka producer init failed",
			"err", err,
		)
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
		if err := ensureTopics(
			cfg,
			topics,
		); err != nil {
			// Не останавливаем worker:
			//
			// production Kafka может запретить auto-create/admin API,
			// хотя сами topics уже существуют.
			log.Warn(
				"ensure topics failed (continuing)",
				"err", err,
			)
		}
	}

	// Heavy provider отвечает за HTTP communication с LLM.
	provider := heavy.New(cfg)

	w := worker.New(
		producer,
		provider,
		topics,
		metrics,
		log,
		cfg.HeavyWorkers,
		cfg.HeavyMaxRetry,
		cfg.HeavyHeartbeat,
	)

	// AUD-41: канал перезапуска — UI будит main через него.
	restartCh := make(chan struct{}, 1)

	mux := newHTTPMux(restartCh, reg)

	httpServer := &http.Server{
		Addr:    cfg.WorkerHTTPAddr,
		Handler: mux,
		// AUD-37 audit: idle keep-alive соединения не копятся
		// бесконечно. WriteTimeout не ставим — SSE-стримы.
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       90 * time.Second,
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	// Kafka consumer group worker.
	//
	// Все replicas worker используют один group:
	//
	//     heavy-llm-worker
	//
	// Поэтому Kafka сама распределяет partitions.
	consumer := kafka.NewConsumer(
		cfg.KafkaBrokers,
		cfg.KafkaWorkerGroup,
		cfg.KafkaRequestTopic,
		cfg.KafkaConsumerStart,
	)

	consumer.SetRewrite(
		cfg.KafkaAddressRewrite,
	)
	consumer.SetTLS(kafkaTLS(cfg))
	consumer.SetMaxMessageBytes(cfg.KafkaMaxMessageBytes)
	consumer.SetRequestTimeout(cfg.KafkaRequestTimeout)

	// AUD-34: экспортер consumer lag (KAFKA_LAG_INTERVAL=0
	// выключает).
	var lagExp *kafka.LagExporter

	if cfg.KafkaLagInterval > 0 {
		le, lerr := kafka.NewLagExporter(
			cfg.KafkaBrokers,
			cfg.KafkaAddressRewrite,
			kafkaTLS(cfg),
			cfg.KafkaWorkerGroup,
			[]string{cfg.KafkaRequestTopic},
			metrics.ConsumerLag,
			log,
		)
		if lerr != nil {
			log.Warn("lag exporter init failed", "err", lerr)
		} else {
			lagExp = le
			go lagExp.Run(ctx, cfg.KafkaLagInterval)
		}
	}

	go func() {
		log.Info(
			"worker HTTP server listening",
			"addr", cfg.WorkerHTTPAddr,
		)

		if err := httpServer.ListenAndServe(); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			log.Error(
				"worker HTTP server stopped",
				"err", err,
			)

			stop()
		}
	}()

	log.Info(
		"worker starting",
		"group", cfg.KafkaWorkerGroup,
		"topic", cfg.KafkaRequestTopic,
		"concurrency", cfg.HeavyWorkers,
	)

	// Run блокирует до shutdown или фатальной ошибки consumer.
	runErrCh := make(chan error, 1)
	go func() { runErrCh <- w.Run(ctx, consumer) }()

	// Typed nil в интерфейсе — не nil: передаём явный nil,
	// иначе workerShutdown вызовет Close у nil-экспортера.
	var lagCloser closer

	if lagExp != nil {
		lagCloser = lagExp
	}

	restartRequested, fatalErr := awaitWorkerStop(
		ctx, restartCh, runErrCh, stop, httpServer, lagCloser,
		producer, log,
	)

	handleWorkerStopResult(restartRequested, fatalErr, log)
}

// handleWorkerStopResult решает судьбу процесса после
// awaitWorkerStop: фатальная ошибка consumer'а — exit 1,
// запрос перезапуска — syscall.Exec. Отделено от main, чтобы
// не раздувать его cyclomatic complexity.
func handleWorkerStopResult(
	restartRequested bool,
	fatalErr error,
	log *slog.Logger,
) {
	if fatalErr != nil {
		//nolint:gocritic // выход из процесса: defer'ы не нужны
		os.Exit(1)
	}

	if restartRequested {
		restart.Exec(log, "worker")
	}
}

// newHTTPMux собирает HTTP-обвязку worker'а: /metrics, /health
// и endpoint перезапуска (AUD-41). Вынесено из main ради
// юнит-тестируемости; семантика не меняется.
func newHTTPMux(
	restartCh chan struct{},
	reg *prometheus.Registry,
) *http.ServeMux {
	mux := http.NewServeMux()

	mux.Handle(
		"/metrics",
		promhttp.HandlerFor(
			reg,
			promhttp.HandlerOpts{},
		),
	)

	mux.HandleFunc(
		"/health",
		func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		},
	)

	// AUD-41: перезапуск worker'а из UI (через proxy gateway'а).
	// Ответ уходит до drain'а: main будится каналом restartCh.
	var restarting atomic.Bool

	mux.HandleFunc(
		"POST /admin/restart",
		func(w http.ResponseWriter, r *http.Request) {
			if !restarting.CompareAndSwap(false, true) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)

				_, _ = w.Write([]byte(`{"error":"worker already restarting"}`))

				return
			}

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(
				`{"restarting":true,"component":"worker"}`))

			restartCh <- struct{}{}
		},
	)

	return mux
}

// closer — минимальное множество методов *kafka.Producer и
// *kafka.LagExporter, нужное graceful-остановке; подмена типа
// ради юнит-тестов без живого брокера (семантика не меняется).
type closer interface {
	Close() error
}

// awaitWorkerStop ждёт завершения consumer'а или сигнала
// перезапуска и выполняет graceful-остановку (AUD-41).
// Возвращает true при запрошенном перезапуске; фатальная
// ошибка consumer'а возвращается вторым значением — вызывающий
// завершает процесс с кодом 1 (решение о выходе вынесено из
// функции ради юнит-тестируемости).
func awaitWorkerStop(
	ctx context.Context,
	restartCh <-chan struct{},
	runErrCh <-chan error,
	stop func(),
	httpServer *http.Server,
	lagExp closer,
	producer closer,
	log *slog.Logger,
) (bool, error) {
	restartRequested := false

	select {
	case runErr := <-runErrCh:
		if runErr != nil && ctx.Err() == nil {
			log.Error(
				"worker stopped with error",
				"err", runErr,
			)

			workerShutdown(httpServer, lagExp, producer, log)

			return false, runErr
		}
	case <-restartCh:
		// AUD-41: перезапуск из UI.
		restartRequested = true

		log.Info("worker restart requested")

		stop()
		<-runErrCh
	}

	workerShutdown(httpServer, lagExp, producer, log)

	return restartRequested, nil
}

// workerShutdown — единая последовательность остановки
// (AUD-41): listener закрыт, активные запросы дорабатываются
// (drain), consumer докоммитил offsets внутри Run, lagExp и
// producer (flush+close) закрываются здесь — пулы соединений
// не утекают при перезапуске.
func workerShutdown(
	httpServer *http.Server,
	lagExp closer,
	producer closer,
	log *slog.Logger,
) {
	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)
	defer cancel()

	_ = httpServer.Shutdown(shutdownCtx)

	if lagExp != nil {
		_ = lagExp.Close()
	}

	_ = producer.Close()

	log.Info("worker stopped")
}

func ensureTopics(
	cfg config.Config,
	topics kafka.Topics,
) error {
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
