package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	instana "github.com/instana/go-sensor"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"github.com/swaggo/swag/example/basic/docs"
	"gitlab.osdev.cloud/f19/vlo/be/cdc-search-svc/internal/consts"
	"gitlab.osdev.cloud/f19/vlo/be/cdc-search-svc/internal/env"
	"gitlab.osdev.cloud/f19/vlo/be/cdc-search-svc/internal/store"
	"go.uber.org/zap"
)

type application struct {
	config      config
	store       store.Storage
	logger      *zap.SugaredLogger
	wg          sync.WaitGroup
	redisClient *redis.ClusterClient
	kafkaWriter *kafka.Writer
}

type config struct {
	port     int
	db       dbConfig
	env      string
	version  string
	redisCfg redisConfig
	kafkaCfg kafkaConfig
}

type dbConfig struct {
	dsn          string
	maxOpenConns int
	maxIdleConns int
	maxIdleTime  string
	maxLifetime  string
}

type redisConfig struct {
	addr      string
	addresses string
	username  string
	password  string
	db        int
}

type kafkaConfig struct {
	brokers []string
}

func (cf *config) getAddr() string {
	return fmt.Sprintf(":%d", cf.port)
}

func (app *application) mount() http.Handler {
	r := chi.NewRouter()

	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)

	r.Use(instanaChiMiddleware)

	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:   []string{env.GetString("CORS_ALLOWED_ORIGIN", "*")},
		AllowedMethods:   []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type", "X-CSRF-Token"},
		ExposedHeaders:   []string{"Link"},
		AllowCredentials: false,
		MaxAge:           300, // Maximum value not ignored by any of major browsers
	}))

	// Set a timeout value on the request context (ctx), that will signal
	// through ctx.Done() that the request has timed out and further
	// processing should be stopped.
	r.Use(middleware.Timeout(60 * time.Second))

	r.Get("/health", app.healthCheckHandler)

	return r
}

func (app *application) run(mux http.Handler) error {
	// Docs
	docs.SwaggerInfo.Version = app.config.version

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := &http.Server{
		Addr:         app.config.getAddr(),
		Handler:      mux,
		WriteTimeout: time.Second * 30,
		ReadTimeout:  time.Second * 10,
		IdleTimeout:  time.Minute,
	}

	shutdown := make(chan error)

	// Handle shutdown signal
	go app.handleShutdown(srv, cancel, shutdown)

	app.startKafkaConsumers(ctx)

	app.logger.Infow("server has started", "addr", app.config.getAddr(), "env", app.config.env)

	err := srv.ListenAndServe()
	if !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	err = <-shutdown
	if err != nil {
		return err
	}

	app.logger.Infow("server has stopped", "addr", app.config.getAddr(), "env", app.config.env)

	return nil
}

func (app *application) handleShutdown(srv *http.Server, cancel context.CancelFunc, done chan<- error) {
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	s := <-quit

	app.logger.Infow("signal caught", "signal", s.String())

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	// Stop HTTP server
	if err := srv.Shutdown(shutdownCtx); err != nil {
		done <- err
		return
	}

	// Cancel background workers
	cancel()

	app.logger.Infow("completing background tasks", "addr", app.config.getAddr(), "env", app.config.env)

	// Blocking until the background goroutines have finished.
	app.wg.Wait()

	done <- nil
}

func (app *application) startKafkaConsumers(ctx context.Context) {
	topicHandlers := map[string]func(context.Context, kafka.Message) error{
		consts.PHONE_NUMBER_TOPIC: app.handlePhoneNumberMessage,
		consts.BANK_ACCOUNT_TOPIC: app.handleBankAccountMessage,
		// consts.BANK_TOPIC:         app.handleBankMessage,
	}

	for topic, handler := range topicHandlers {
		topic := topic
		handler := handler
		app.background(func() {
			app.consumeKafkaTopic(ctx, topic, handler)
		})
	}
}

func (app *application) consumeKafkaTopic(ctx context.Context, topic string, handler func(context.Context, kafka.Message) error) {
	groupID := fmt.Sprintf("%s-%s", consts.SERVICE_NAME, topic)

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: app.config.kafkaCfg.brokers,
		Topic:   topic,
		GroupID: groupID,
	})

	defer r.Close()
	app.logger.Infow("Kafka consumer started", "topic", topic)

	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				app.logger.Infow("Kafka consumer stopped", "topic", topic)
				return
			}
			app.logger.Errorw("Kafka read error", "err", err)
			continue
		}

		if err := handler(ctx, m); err != nil {
			app.logger.Errorw("handler failed", "topic", topic, "err", err)
			// Optionally: DLQ or retry
		}
	}
}

func instanaChiMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Sử dụng Instana's built-in HTTP instrumentation
		instana.TracingHandlerFunc(instana.NewSensor("cdc-search-svc"), r.URL.Path,
			func(w http.ResponseWriter, r *http.Request) {
				next.ServeHTTP(w, r)
			})(w, r)
	})
}
