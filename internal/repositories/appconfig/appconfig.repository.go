// Package appconfig reads admin-edited settings from app_configs. The table
// is written only by core-api; this service only reads it.
package appconfig

import (
	"context"
	"fmt"

	"event/ingestion-service/internal/config"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	db *pgxpool.Pool
}

func NewRepository(db *pgxpool.Pool) *Repository {
	return &Repository{db: db}
}

// LoadAll matches config.StoredValueLoader.
func (r *Repository) LoadAll(ctx context.Context) ([]config.StoredValue, error) {
	rows, err := r.db.Query(ctx, `SELECT key, value, value_encrypted, is_secret FROM app_configs`)
	if err != nil {
		return nil, fmt.Errorf("query app_configs: %w", err)
	}
	defer rows.Close()

	values := make([]config.StoredValue, 0)
	for rows.Next() {
		var value config.StoredValue
		if err := rows.Scan(&value.Key, &value.Value, &value.ValueEncrypted, &value.IsSecret); err != nil {
			return nil, fmt.Errorf("scan app_configs: %w", err)
		}
		values = append(values, value)
	}
	return values, rows.Err()
}
