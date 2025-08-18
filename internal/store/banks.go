package store

import (
	"context"
	"database/sql"
)

type Bank struct {
	ID       string `json:"id"`
	Code     string `json:"code"`
	ImageUrl string `json:"image_url"`
	Name     string `json:"name"`
}

type BankStore struct {
	db *sql.DB
}

func (s *BankStore) GetByID(ctx context.Context, bankID string) (*Bank, error) {
	if bankID == "" {
		return nil, ErrNotFound
	}

	query := `
		SELECT id, code, image_url, name
		FROM bank
		WHERE id = $1
	`

	ctx, cancel := context.WithTimeout(ctx, QueryTimeoutDuration)
	defer cancel()

	bank := &Bank{}
	err := s.db.QueryRowContext(ctx, query, bankID).Scan(
		&bank.ID,
		&bank.Code,
		&bank.ImageUrl,
		&bank.Name,
	)

	if err != nil {
		switch err {
		case sql.ErrNoRows:
			return nil, ErrNotFound
		default:
			return nil, err
		}
	}

	return bank, nil
}
