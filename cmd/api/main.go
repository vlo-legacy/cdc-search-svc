package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"gitlab.osdev.cloud/f19/vlo/be/cdc-search-svc/internal/db"
	"gitlab.osdev.cloud/f19/vlo/be/cdc-search-svc/internal/env"
	"gitlab.osdev.cloud/f19/vlo/be/cdc-search-svc/internal/store"

	instana "github.com/instana/go-sensor"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

func main() {
	args := os.Args
	cmd := "serve"
	if len(args) > 1 {
		cmd = args[1]
	}

	switch cmd {
	case "serve":
		startApp()
	case "redis-migrate":
		runRedisMigrations()
	default:
		log.Fatalf("Unknown command: %s", cmd)
	}
}

func startApp() {
	cfg := config{
		port: env.GetInt("PORT", 4000),
		db: dbConfig{
			dsn:          env.GetString("DB_DSN", ""),
			maxOpenConns: env.GetInt("DB_MAX_OPEN_CONNS", 30),
			maxIdleConns: env.GetInt("DB_MAX_IDLE_CONNS", 30),
			maxIdleTime:  env.GetString("DB_MAX_IDLE_TIME", "15m"),
			maxLifetime:  env.GetString("DB_MAX_LIFETIME", "0m"),
		},
		dbContact: dbConfig{
			dsn:          env.GetString("DB_CONTACT_DSN", ""),
			maxOpenConns: env.GetInt("DB_CONTACT_MAX_OPEN_CONNS", 30),
			maxIdleConns: env.GetInt("DB_CONTACT_MAX_IDLE_CONNS", 30),
			maxIdleTime:  env.GetString("DB_CONTACT_MAX_IDLE_TIME", "15m"),
			maxLifetime:  env.GetString("DB_CONTACT_MAX_LIFETIME", "0m"),
		},
		redisCfg: redisConfig{
			addr:      env.GetString("REDIS_ADDR", "localhost:6379"),
			username:  env.GetString("REDIS_USERNAME", ""),
			password:  env.GetString("REDIS_PASSWORD", ""),
			db:        env.GetInt("REDIS_DB", 0),
			searchTtl: env.GetInt("REDIS_SEARCH_TTL", 15*24*60),
		},
		env:     env.GetString("ENV", "development"),
		version: env.GetString("SERVICE_VERSION", "1.0.0"),
		kafkaCfg: kafkaConfig{
			brokers: strings.Split(env.GetString("KAFKA_BROKERS", "localhost:9092"), ","),
		},
	}

	logger := zap.Must(zap.NewProduction()).Sugar()
	defer logger.Sync()

	database, err := db.New(
		cfg.db.dsn,
		cfg.db.maxOpenConns,
		cfg.db.maxIdleConns,
		cfg.db.maxIdleTime,
		cfg.db.maxLifetime,
	)
	if err != nil {
		logger.Fatal(err)
	}
	defer database.Close()
	logger.Info("database connection pool established")

	storage := store.NewStorage(database)

	dbContact, err := db.New(
		cfg.dbContact.dsn,
		cfg.dbContact.maxOpenConns,
		cfg.dbContact.maxIdleConns,
		cfg.dbContact.maxIdleTime,
		cfg.dbContact.maxLifetime,
	)
	if err != nil {
		logger.Fatal(err)
	}
	defer dbContact.Close()
	logger.Info("database connection pool established")

	storeContact := store.NewStorageContact(dbContact)

	addresses := []string{cfg.redisCfg.addr}
	if cfg.redisCfg.addresses != "" {
		addresses = strings.Split(cfg.redisCfg.addresses, ",")
	}

	redisClusterClient := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: addresses,
	})

	defer redisClusterClient.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := redisClusterClient.Ping(ctx).Err(); err != nil {
		logger.Fatalf("failed to connect to Redis: %v", err)
	} else {
		logger.Info("Redis cache connection established")
	}

	kafkaWriter := &kafka.Writer{
		Addr:         kafka.TCP(cfg.kafkaCfg.brokers...),
		RequiredAcks: kafka.RequireAll,
	}
	defer kafkaWriter.Close()

	env := env.GetString("ENV", "development")

	if env == "production" {
		instana.InitCollector(&instana.Options{
			Service:           "cdc-search-svc",
			EnableAutoProfile: true,
			Tracer:            instana.TracerOptions{},
		})
		logger.Info("Instana collector initialized")
	}

	app := &application{
		config:       cfg,
		store:        storage,
		storeContact: storeContact,
		redisClient:  redisClusterClient,
		logger:       logger,
		kafkaWriter:  kafkaWriter,
	}

	mux := app.mount()
	if err := app.run(mux); err != nil {
		logger.Fatalw("server exited with error", "error", err)
	}
}

func runRedisMigrations() {
	logger := zap.Must(zap.NewProduction()).Sugar()
	defer logger.Sync()

	redisAddr := env.GetString("REDIS_ADDR", "")
	if redisAddr == "" {
		logger.Fatal("REDIS_ADDR env is required")
	}

	redisClient := redis.NewClient(&redis.Options{
		Addr:     redisAddr,
		Username: env.GetString("REDIS_USERNAME", ""),
		Password: env.GetString("REDIS_PASSWORD", ""),
		DB:       env.GetInt("REDIS_DB", 0),
	})
	defer redisClient.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := redisClient.Ping(ctx).Err(); err != nil {
		logger.Fatalf("failed to connect to Redis: %v", err)
	}
	logger.Info("Redis cache connection established")

	if err := createIdentifyIndex(ctx, logger, redisClient); err != nil {
		logger.Fatalf("failed to create identity profile index: %v", err)
	}

	logger.Info("All Redis indexes created (or already exist)")
}

func createIdentifyIndex(ctx context.Context, logger *zap.SugaredLogger, rdb *redis.Client) error {
	err := rdb.Do(ctx, "FT.CREATE", "idx:identify", "ON", "JSON",
		"PREFIX", "1", "identify:",
		"SCHEMA",
		"$.type", "AS", "type", "TAG",
		"$.name", "AS", "name", "TEXT",
		"$.number", "AS", "number", "TAG",
		"$.phone_type", "AS", "phone_type", "TAG",
	).Err()

	if err != nil && !strings.Contains(err.Error(), "Index already exists") {
		return fmt.Errorf("failed to create Redis index idx:identify: %w", err)
	}

	logger.Info("Ensured Redis index: idx:identify")
	return nil
}
