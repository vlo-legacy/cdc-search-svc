package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type PhoneNumberHistory struct {
	ID             uuid.UUID  `json:"id"`
	Phone          string     `json:"phone"`
	Name           string     `json:"name"`
	Classification int        `json:"classification"`
	Type           int        `json:"type"`
	SpamScore      *float64   `json:"spam_score"`
	UserID         *uuid.UUID `json:"user_id"`
	Source         int        `json:"source"`
	ChangeCount    int        `json:"change_count"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

type PhoneNumberHistoryStore struct {
	dbContact *sql.DB
}

func (s *PhoneNumberHistoryStore) Create(ctx context.Context, phoneNumberHistory *PhoneNumberHistory) (*uuid.UUID, error) {
	if phoneNumberHistory.Phone == "" {
		return nil, ErrNotFound
	}

	query := `
		INSERT INTO phone_number_histories (id, phone, name, classification, type, spam_score, user_id, source, change_count, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
	`

	ctx, cancel := context.WithTimeout(ctx, QueryTimeoutDuration)
	defer cancel()

	_, err := s.dbContact.ExecContext(ctx, query, phoneNumberHistory.ID, phoneNumberHistory.Phone, phoneNumberHistory.Name, phoneNumberHistory.Classification,
		phoneNumberHistory.Type, phoneNumberHistory.SpamScore, phoneNumberHistory.UserID, phoneNumberHistory.Source, phoneNumberHistory.ChangeCount, phoneNumberHistory.UpdatedAt)

	if err != nil {
		fmt.Println("err", err)
		return nil, err
	}

	return &phoneNumberHistory.ID, nil
}
