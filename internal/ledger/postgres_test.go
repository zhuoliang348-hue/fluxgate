package ledger

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Script just the pgx methods used by this adapter. The Docker suite also
// executes these statements against PostgreSQL under concurrent row locks.
type scriptDB struct {
	pgx.Tx
	t                  *testing.T
	reads              []scanRow
	writes             []string
	tx                 bool
	commits, rollbacks int
}

type scanRow []any

func (row scanRow) Scan(dst ...any) error {
	if row == nil {
		return pgx.ErrNoRows
	}
	if len(row) != len(dst) {
		return errors.New("unexpected column count")
	}
	for i, v := range row {
		reflect.ValueOf(dst[i]).Elem().Set(reflect.ValueOf(v))
	}
	return nil
}

func (s *scriptDB) Begin(context.Context) (pgx.Tx, error) {
	if s.tx {
		s.t.Fatal("nested transaction")
	}
	s.tx = true
	return s, nil
}

func (s *scriptDB) Commit(context.Context) error { s.tx = false; s.commits++; return nil }
func (s *scriptDB) Rollback(context.Context) error {
	if s.tx {
		s.rollbacks++
		s.tx = false
	}
	return nil
}

func (s *scriptDB) QueryRow(_ context.Context, q string, _ ...any) pgx.Row {
	if strings.Contains(q, "FOR UPDATE") && !s.tx {
		s.t.Fatal("unlocked read")
	}
	row := s.reads[0]
	s.reads = s.reads[1:]
	return row
}

func (s *scriptDB) Exec(_ context.Context, q string, _ ...any) (pgconn.CommandTag, error) {
	if !s.tx || len(s.writes) == 0 || !strings.HasPrefix(q, s.writes[0]) {
		s.t.Fatal("unexpected write", q)
	}
	s.writes = s.writes[1:]
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func TestPGTransactions(t *testing.T) {
	db := &scriptDB{t: t}
	ctx := t.Context()
	s := &PGStore{db}
	hash := strings.Repeat("a", 64)
	key := Key{TenantID: "t", KeyID: "k", BalanceMicros: 100}
	if s.SeedKey(ctx, "short", key) != ErrInvalid {
		t.Fatal("invalid hash")
	}
	db.writes = []string{"INSERT INTO tenants", "INSERT INTO api_keys", "INSERT INTO ledger_reservations", "UPDATE tenants", "UPDATE ledger_reservations", "UPDATE tenants"}
	if err := s.SeedKey(ctx, hash, key); err != nil {
		t.Fatal(err)
	}
	db.reads = []scanRow{{"t", "k", false, int64(0), int64(0), int64(100), []string{"m"}}, {int64(100), int64(0), int64(0), int64(0)}}
	if k, err := s.ValidateAPIKey(ctx, hash); err != nil || k.KeyID != "k" {
		t.Fatal(k, err)
	}
	if b, err := s.GetTenantBalance(ctx, "t"); err != nil || b.BalanceMicros != 100 {
		t.Fatal(b, err)
	}
	balance := func(amount, held int64) scanRow { return scanRow{amount, held, int64(0)} }
	receipt := func(state string) scanRow {
		return scanRow{"t", "k", "m", int64(50), state, int64(50), int64(0), int64(0)}
	}
	reserve := func() (Result, error) { return s.Reserve(ctx, "r", "t", "k", "m", 50) }
	db.reads = []scanRow{balance(20, 0), nil, balance(100, 0), nil, balance(50, 50), receipt(reserved), receipt(reserved), balance(50, 50), receipt(settled), nil}
	if _, err := reserve(); err != ErrInsufficientQuota {
		t.Fatal(err)
	}
	if r, err := reserve(); err != nil || !r.Reserved {
		t.Fatal(r, err)
	}
	if r, err := reserve(); err != nil || !r.AlreadyExists {
		t.Fatal(r, err)
	}
	if r, err := s.Settle(ctx, "r", 20, 3, 1); err != nil || r.RefundedMicros != 30 {
		t.Fatal(r, err)
	}
	if r, err := s.Refund(ctx, "r", "late"); err != nil || r.Refunded {
		t.Fatal(r, err)
	}
	if _, err := s.Refund(ctx, "x", ""); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, err := s.Reserve(ctx, "", "t", "k", "m", 0); err != ErrInvalid {
		t.Fatal(err)
	}
	if _, err := s.Settle(ctx, "r", -1, 0, 0); err != ErrInvalid {
		t.Fatal(err)
	}
	if dbError(&pgconn.PgError{Code: "23505"}) != ErrConflict || dbError(&pgconn.PgError{Code: "23503"}) != ErrNotFound {
		t.Fatal("SQL error mapping")
	}
	if _, err := s.IngestUsageBatch(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.IngestUsageBatch(ctx, []*UsageEvent{nil}); err != ErrInvalid {
		t.Fatal(err)
	}
	if db.commits != 5 || db.rollbacks != 2 || len(db.reads)+len(db.writes) != 0 {
		t.Fatalf("unfinished SQL script: %+v", db)
	}
}
