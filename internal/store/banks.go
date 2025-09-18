package store

import (
	"context"
	"database/sql"
)

type Bank struct {
	ID          string  `json:"id"`
	CreatedAt   int64   `json:"created_at"`
	UpdatedAt   int64   `json:"updated_at"`
	Code        string  `json:"code"`
	ImageUrl    *string `json:"image_url"`
	Name        string  `json:"name"`
	Status      int     `json:"status"`
	SwiftCode   *string `json:"swift_code"`
	Description *string `json:"description"`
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

func (s BankStore) Create(ctx context.Context, bank *Bank) error {
	query := `
		INSERT INTO bank (id, code, image_url, name, status, swift_code, description)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`

	ctx, cancel := context.WithTimeout(ctx, QueryTimeoutDuration)
	defer cancel()

	_, err := s.db.ExecContext(ctx, query, bank.ID, bank.Code, bank.ImageUrl, bank.Name, bank.Status, bank.SwiftCode, bank.Description)
	return err
}

func (s BankStore) Update(ctx context.Context, bank *Bank) error {
	query := `
		UPDATE bank SET code = $2, image_url = $3, name = $4, status = $5, swift_code = $6, description = $7 WHERE id = $1
	`

	ctx, cancel := context.WithTimeout(ctx, QueryTimeoutDuration)
	defer cancel()

	_, err := s.db.ExecContext(ctx, query, bank.ID, bank.Code, bank.ImageUrl, bank.Name, bank.Status, bank.SwiftCode, bank.Description)
	return err
}

func (s BankStore) Delete(ctx context.Context, bankID string) error {
	query := `
		DELETE FROM bank WHERE id = $1
	`

	ctx, cancel := context.WithTimeout(ctx, QueryTimeoutDuration)
	defer cancel()

	_, err := s.db.ExecContext(ctx, query, bankID)
	return err
}
