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
	Users *UserStore
}

type StorageContact struct {
	PhoneNumberHistories *PhoneNumberHistoryStore
}

func NewStorage(db *sql.DB) Storage {
	return Storage{
		Banks: &BankStore{db: db},
		Users: &UserStore{db: db},
	}
}

func NewStorageContact(db *sql.DB) StorageContact {
	return StorageContact{
		PhoneNumberHistories: &PhoneNumberHistoryStore{dbContact: db},
	}
}
