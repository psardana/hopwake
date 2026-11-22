// Package latest keeps each device's latest reading per message type in
// Postgres, the way a pipeline's store keeps what its API serves. The
// reference scenarios' stores write it; reference/readingsapi reads it.
package latest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Reading is one stored reading: enough to serve it, and to mark it served
// under the same journey ID as the hops before (by sequence number when the
// device numbers its readings, else by message type and time).
type Reading struct {
	Device string          `json:"device"`
	Type   string          `json:"type,omitempty"`
	Seq    uint64          `json:"seq,omitempty"`
	Time   time.Time       `json:"time"`
	Data   json.RawMessage `json:"data"`
}

const schema = `CREATE TABLE IF NOT EXISTS latest_readings (
	device text NOT NULL,
	type text NOT NULL,
	seq bigint NOT NULL,
	at text NOT NULL, -- RFC 3339 as the reading carried it: a journey ID by time needs it exact
	data jsonb NOT NULL,
	stored_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (device, type))`

// Store is the table, in a pool.
type Store struct{ pool *pgxpool.Pool }

// Open connects, waiting up to a minute for Postgres, and makes the table.
func Open(ctx context.Context, dsn string) (*Store, error) {
	deadline := time.Now().Add(time.Minute)
	for {
		pool, err := pgxpool.New(ctx, dsn)
		if err == nil {
			if err = pool.Ping(ctx); err == nil {
				if _, err = pool.Exec(ctx, schema); err == nil {
					return &Store{pool: pool}, nil
				}
			}
			pool.Close()
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("postgres: %w", err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// Put keeps r as its device's latest reading of its type.
func (s *Store) Put(ctx context.Context, r Reading) error {
	if !json.Valid(r.Data) {
		return errors.New("data is not JSON")
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO latest_readings (device, type, seq, at, data) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (device, type) DO UPDATE SET seq = EXCLUDED.seq, at = EXCLUDED.at, data = EXCLUDED.data, stored_at = now()`,
		r.Device, r.Type, int64(r.Seq), r.Time.UTC().Format(time.RFC3339Nano), string(r.Data))
	return err
}

// Get returns a device's latest readings, one per message type.
func (s *Store) Get(ctx context.Context, device string) ([]Reading, error) {
	rows, err := s.pool.Query(ctx, `SELECT type, seq, at, data::text FROM latest_readings WHERE device = $1 ORDER BY type`, device)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Reading{}
	for rows.Next() {
		var r Reading
		var seq int64
		var at, data string
		if err := rows.Scan(&r.Type, &seq, &at, &data); err != nil {
			return nil, err
		}
		t, err := time.Parse(time.RFC3339Nano, at)
		if err != nil {
			return nil, err
		}
		r.Device, r.Seq, r.Data, r.Time = device, uint64(seq), json.RawMessage(data), t
		out = append(out, r)
	}
	return out, rows.Err()
}

// Close closes the pool.
func (s *Store) Close() { s.pool.Close() }
