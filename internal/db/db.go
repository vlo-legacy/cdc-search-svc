package db

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func New(dsn string, maxOpenConns, maxIdleConns int, maxIdleTime, maxLifetime string) (*sql.DB, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(maxOpenConns)
	db.SetMaxIdleConns(maxIdleConns)

	// Add "ms" if the string is numeric-only
	if _, err := strconv.Atoi(maxIdleTime); err == nil {
		fmt.Println(maxIdleTime)
		maxIdleTime += "ms"
	}
	if _, err := strconv.Atoi(maxLifetime); err == nil {
		maxLifetime += "ms"
	}

	idleDuration, err := time.ParseDuration(maxIdleTime)
	if err != nil {
		return nil, fmt.Errorf("invalid maxIdleTime duration: %w", err)
	}
	db.SetConnMaxIdleTime(idleDuration)

	lifetimeDuration, err := time.ParseDuration(maxLifetime)
	if err != nil {
		return nil, fmt.Errorf("invalid maxLifetime duration: %w", err)
	}
	db.SetConnMaxLifetime(lifetimeDuration)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err = db.PingContext(ctx); err != nil {
		return nil, err
	}

	return db, nil
}

func NewContact(dsn string, maxOpenConns, maxIdleConns int, maxIdleTime, maxLifetime string) (*sql.DB, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(maxOpenConns)
	db.SetMaxIdleConns(maxIdleConns)

	idleDuration, err := time.ParseDuration(maxIdleTime)
	if err != nil {
		return nil, fmt.Errorf("invalid maxIdleTime duration: %w", err)
	}
	db.SetConnMaxIdleTime(idleDuration)

	lifetimeDuration, err := time.ParseDuration(maxLifetime)
	if err != nil {
		return nil, fmt.Errorf("invalid maxLifetime duration: %w", err)
	}
	db.SetConnMaxLifetime(lifetimeDuration)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err = db.PingContext(ctx); err != nil {
		return nil, err
	}

	return db, nil
}
