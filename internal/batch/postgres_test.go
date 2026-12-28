package batch

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// Exercise the pgx adapter without Docker. The same store contract runs with
// actual locks, COPY and concurrent transactions in TestPGContract.
type sqlScript struct {
	pgx.Tx
	rows      []testRow
	writes    []string
	duplicate bool
	inTx      bool
	t         *testing.T
}

type testRow []any

func (row testRow) Scan(dst ...any) error {
	if len(row) == 0 {
		return pgx.ErrNoRows
	}
	if len(row) != len(dst) {
		return ErrInvalid
	}
	for n, v := range row {
		reflect.ValueOf(dst[n]).Elem().Set(reflect.ValueOf(v))
	}
	return nil
}
func (db *sqlScript) Begin(context.Context) (pgx.Tx, error) { db.inTx = true; return db, nil }
func (db *sqlScript) Commit(context.Context) error          { db.inTx = false; return nil }
func (db *sqlScript) Rollback(context.Context) error        { db.inTx = false; return nil }
func (db *sqlScript) QueryRow(_ context.Context, q string, _ ...any) pgx.Row {
	if strings.Contains(q, "FOR UPDATE") && !db.inTx {
		db.t.Fatal("lock without transaction")
	}
	row := db.rows[0]
	db.rows = db.rows[1:]
	return row
}
func (db *sqlScript) Exec(_ context.Context, q string, _ ...any) (pgconn.CommandTag, error) {
	if !db.inTx || len(db.writes) == 0 || !strings.HasPrefix(q, db.writes[0]) {
		db.t.Fatal("unexpected write", q)
	}
	db.writes = db.writes[1:]
	if db.duplicate && strings.HasPrefix(q, "INSERT") {
		return pgconn.NewCommandTag("INSERT 0 0"), nil
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}
func (db *sqlScript) CopyFrom(_ context.Context, _ pgx.Identifier, cols []string, src pgx.CopyFromSource) (int64, error) {
	var n int64
	for src.Next() {
		values, err := src.Values()
		if err != nil || len(cols) != len(values) || values[2] != RequestID("id", int(n)) {
			db.t.Fatal(values, err)
		}
		n++
	}
	return n, src.Err()
}

func TestSQLAdapter(t *testing.T) {
	ctx := t.Context()
	db := &sqlScript{t: t}
	s := NewPGStore(nil)
	s.db = db
	parent := testRow{"id", "idem", "tenant", "key", Queued, "low", 3, 1, 0, 0, 0, "", "", time.Now(), pgtype.Timestamptz{}}
	item := testRow{"id", 0, RequestID("id", 0), RequestID("id", 0), "m", []byte("{}"), Queued, []byte(nil), "", "", 0, int64(0), time.Now(), int64(0), false, "", 0}
	db.rows = []testRow{parent, parent, item, parent, item, parent, parent, item, parent, item, nil, nil, nil, parent, nil}
	db.writes = []string{"INSERT INTO batches", "INSERT INTO batches", "UPDATE batch_items", "UPDATE batches", "UPDATE batch_items", "UPDATE batches", "UPDATE batch_items", "UPDATE batches"}
	in := Batch{ID: "id", TenantID: "tenant", Priority: "low", MaxRetries: 3, IdempotencyKey: "idem"}
	for _, dup := range []bool{false, true} {
		db.duplicate = dup
		b, err := s.Create(ctx, in, sample(1))
		check(t, err)
		if b.ID != "id" {
			t.Fatal(b)
		}
	}
	_, _, err := s.Start(ctx, "id", 0, 1, 1)
	check(t, err)
	_, won, err := s.Finish(ctx, "id", 0, 2, Result{Status: Failed})
	check(t, err)
	if !won {
		t.Fatal("missing finish")
	}
	_, won, err = s.Cancel(ctx, "id")
	check(t, err)
	if !won {
		t.Fatal("missing cancellation")
	}
	_, err = s.Get(ctx, "id")
	check(t, err)
	_, err = s.Item(ctx, "id", 0)
	check(t, err)
	if _, _, err = s.Finish(ctx, "id", 0, 3, Result{Status: Completed}); err != ErrStale {
		t.Fatal(err)
	}
	if _, err = s.Get(ctx, "none"); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, err = s.Item(ctx, "id", 1); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, _, err = s.Cancel(ctx, "none"); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, _, err = s.Start(ctx, "id", 1, 1, 1); err != ErrNotFound {
		t.Fatal(err)
	}
	if len(db.rows)+len(db.writes) > 0 || db.inTx {
		t.Fatal("unfinished transaction")
	}
}
