package sqlbackend

import (
	"context"
	"database/sql"
	"log/slog"

	_ "modernc.org/sqlite"

	"github.com/dynoinc/gh-go/internal/sqlbackend/sqlgen"
)

type Backend interface {
	Put(ctx context.Context, key int64, value string) error
	Get(ctx context.Context, key int64) (string, error)
}

type sqliteBackend struct {
	q *sqlgen.Queries
}

// New returns an in-memory backend and a cleanup function for its owner.
func New(ctx context.Context) (Backend, func(), error) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return nil, nil, err
	}

	cleanup := func() {
		if err := db.Close(); err != nil {
			slog.Error("close backend", "error", err)
		}
	}

	// Each SQLite :memory: connection has its own schema and data.
	db.SetMaxOpenConns(1)

	if err := runMigrations(db); err != nil {
		cleanup()
		return nil, nil, err
	}

	return &sqliteBackend{q: sqlgen.New(db)}, cleanup, nil
}

func (s *sqliteBackend) Put(ctx context.Context, key int64, value string) error {
	_, err := s.q.Put(ctx, sqlgen.PutParams{
		Key:   key,
		Value: value,
	})
	return err
}

func (s *sqliteBackend) Get(ctx context.Context, key int64) (string, error) {
	get, err := s.q.Get(ctx, key)
	if err != nil {
		return "", err
	}
	return get.Value, nil
}
