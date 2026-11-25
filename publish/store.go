package publish

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	schemaLock int64 = 947211301
	sealLock   int64 = 947211302
	sweepLock  int64 = 947211303
)

//go:embed schema.sql
var schema string

type Store struct {
	pool   *pgxpool.Pool
	guards *pgxpool.Pool
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	config.MaxConns = 20
	config.MinConns = 0
	config.MaxConnIdleTime = time.Minute
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	guardConfig := config.Copy()
	guardConfig.MaxConns = 8
	guards, err := pgxpool.NewWithConfig(ctx, guardConfig)
	if err != nil {
		pool.Close()
		return nil, err
	}
	store := &Store{pool: pool, guards: guards}
	if err := store.init(ctx); err != nil {
		store.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) Close() {
	s.guards.Close()
	s.pool.Close()
}

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Store) init(ctx context.Context) error {
	return s.transact(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock($1)", schemaLock); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema, pgx.QueryExecModeSimpleProtocol)
		return err
	})
}

func (s *Store) transact(ctx context.Context, fn func(pgx.Tx) error) error {
	return s.transactOptions(ctx, pgx.TxOptions{}, fn)
}

func (s *Store) transactOptions(ctx context.Context, opts pgx.TxOptions, fn func(pgx.Tx) error) error {
	return transact(ctx, s.pool, opts, fn)
}

func transact(ctx context.Context, pool *pgxpool.Pool, opts pgx.TxOptions, fn func(pgx.Tx) error) error {
	tx, err := pool.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer func() {
		release, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = tx.Rollback(release)
	}()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type scanner interface {
	Scan(...any) error
}

type reader interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

func collect[T any](rows pgx.Rows, err error, scan func(scanner) (T, error)) ([]T, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]T, 0)
	for rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func missing(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func readJSON(raw []byte, value any) error {
	if err := json.Unmarshal(raw, value); err != nil {
		return fmt.Errorf("decode stored metadata: %w", err)
	}
	return nil
}

type Guard struct {
	lock bool
}

func (s *Store) WhileCollecting(ctx context.Context, run func(Guard) error) error {
	return transact(ctx, s.guards, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock($1)", sweepLock); err != nil {
			return err
		}
		return run(Guard{lock: true})
	})
}

func (s *Store) WhileProducing(ctx context.Context, run func() error) error {
	return transact(ctx, s.guards, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock_shared($1)", sweepLock); err != nil {
			return err
		}
		return run()
	})
}
