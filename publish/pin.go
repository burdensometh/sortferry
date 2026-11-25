package publish

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

func scanPin(row scanner) (Pin, error) {
	var pin Pin
	err := row.Scan(&pin.Ticket, &pin.Lane, &pin.Generation, &pin.ExpiresAt)
	return pin, missing(err)
}

func (s *Store) Pin(ctx context.Context, lane string, gen int64, ticket string, ttl time.Duration) (Pin, error) {
	if !ValidLabel(ticket) || ttl < time.Second || ttl > 24*time.Hour {
		return Pin{}, errors.New("invalid ticket or lease duration")
	}
	var pin Pin
	err := s.transact(ctx, func(tx pgx.Tx) error {
		g, err := generation(ctx, tx, gen)
		if err != nil {
			return err
		}
		if g.Lane != lane {
			return ErrNotFound
		}
		pin, err = scanPin(tx.QueryRow(ctx,
			`INSERT INTO sf_pins(ticket,lane,generation,expires_at)
			VALUES($1,$2,$3,clock_timestamp()+($4::bigint * interval '1 millisecond'))
			RETURNING ticket,lane,generation,expires_at`, ticket, lane, gen, ttl.Milliseconds()))
		return err
	})
	return pin, err
}

func (s *Store) GetPin(ctx context.Context, ticket string) (Pin, error) {
	pin, err := scanPin(s.pool.QueryRow(ctx,
		"SELECT ticket,lane,generation,expires_at FROM sf_pins WHERE ticket=$1 AND expires_at>clock_timestamp()", ticket))
	if errors.Is(err, ErrNotFound) {
		return Pin{}, ErrExpired
	}
	return pin, err
}

func (s *Store) RenewPin(ctx context.Context, ticket string, ttl time.Duration) (Pin, error) {
	if ttl < time.Second || ttl > 24*time.Hour {
		return Pin{}, errors.New("invalid lease duration")
	}
	pin, err := scanPin(s.pool.QueryRow(ctx,
		`UPDATE sf_pins SET expires_at=clock_timestamp()+($2::bigint * interval '1 millisecond')
		WHERE ticket=$1 AND expires_at>clock_timestamp() RETURNING ticket,lane,generation,expires_at`,
		ticket, ttl.Milliseconds()))
	if errors.Is(err, ErrNotFound) {
		return Pin{}, ErrExpired
	}
	return pin, err
}

func (s *Store) RevokePin(ctx context.Context, ticket string) error {
	tag, err := s.pool.Exec(ctx, "DELETE FROM sf_pins WHERE ticket=$1", ticket)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

func (s *Store) Pins(ctx context.Context, lane string) ([]Pin, error) {
	rows, err := s.pool.Query(ctx, `SELECT ticket,lane,generation,expires_at FROM sf_pins
		WHERE lane=$1 AND expires_at>clock_timestamp() ORDER BY expires_at,ticket`, lane)
	return collect(rows, err, scanPin)
}
