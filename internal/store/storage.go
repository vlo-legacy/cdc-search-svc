package store

import (
	"database/sql"
	"errors"
	"time"
)

var (
	ErrNotFound          = errors.New("resource not found")
	ErrConflict          = errors.New("resource already exists")
	QueryTimeoutDuration = time.Second * 5
)

type Storage struct {
	Banks *BankStore
}

func NewStorage(db *sql.DB) Storage {
	return Storage{
		Banks: &BankStore{db: db},
	}
}
