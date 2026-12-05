package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/jmoiron/sqlx"
)

type Repository struct {
	db *sqlx.DB
}

func NewRepository(db *sqlx.DB) *Repository {
	return &Repository{
		db: db,
	}
}

func (r *Repository) Create(ctx context.Context, name string) (*Driver, error) {
	var driver Driver
	err := r.db.GetContext(ctx, &driver, "INSERT INTO drivers (name, status) VALUES ($1, $2) RETURNING id, name, status, created_at, updated_at", name, StatusOffline)
	if err != nil {
		return nil, fmt.Errorf("create driver: %w", err)
	}

	return &driver, nil
}

func (r *Repository) GetByID(ctx context.Context, id string) (*Driver, error) {
	var driver Driver

	err := r.db.GetContext(ctx, &driver, "SELECT id, name, status, created_at, updated_at FROM drivers WHERE id = $1", id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("driver get by id: %w", err)
	}

	return &driver, err
}

func (r *Repository) List(ctx context.Context) ([]Driver, error) {
	drivers := []Driver{}
	err := r.db.SelectContext(ctx, &drivers, "SELECT id, name, status, created_at, updated_at FROM drivers")
	if err != nil {
		return make([]Driver, 0), fmt.Errorf("list drivers: %w", err)
	}

	return drivers, nil
}

func (r *Repository) updateStatus(ctx context.Context, id string, newStatus DriverStatus, possibleStatuses []DriverStatus) error {
	query, args, err := sqlx.In("UPDATE drivers SET status = ?, updated_at = NOW() WHERE id = ? AND status IN (?)", newStatus, id, possibleStatuses)
	if err != nil {
		return err
	}

	query = r.db.Rebind(query)
	if _, err := r.db.ExecContext(ctx, query, args...); err != nil {
		return err
	}
	return nil
}

func (r *Repository) TryGoOffline(ctx context.Context, id string) error {
	return r.updateStatus(ctx, id, StatusOffline, []DriverStatus{StatusAvailable})
}

func (r *Repository) TryGoOnline(ctx context.Context, id string) error {
	return r.updateStatus(ctx, id, StatusAvailable, []DriverStatus{StatusOffline})
}
