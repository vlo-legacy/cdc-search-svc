package store

import (
	"context"
	"database/sql"
)

type User struct {
	ID       string  `json:"id"`
	Avatar   *string `json:"avatar"`
	FullName string  `json:"full_name"`
	Phone    string  `json:"phone"`
}

type UserStore struct {
	db *sql.DB
}

func (s *UserStore) GetByID(ctx context.Context, userID string) (*User, error) {
	if userID == "" {
		return &User{}, nil
	}

	query := `
		SELECT id, avatar, full_name, phone
		FROM users
		WHERE id = $1
	`

	ctx, cancel := context.WithTimeout(ctx, QueryTimeoutDuration)
	defer cancel()

	user := &User{}
	err := s.db.QueryRowContext(ctx, query, userID).Scan(
		&user.ID,
		&user.Avatar,
		&user.FullName,
		&user.Phone,
	)

	if err != nil {
		switch err {
		case sql.ErrNoRows:
			return nil, ErrNotFound
		default:
			return nil, err
		}
	}

	return user, nil
}
