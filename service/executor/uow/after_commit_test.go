package uow

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
)

func TestAfterCommitRequiresSuccessfulRootCommit(t *testing.T) {
	for _, name := range []string{"success", "later writer rejection", "flush failure", "commit failure"} {
		t.Run(name, func(t *testing.T) {
			dsn := filepath.Join(t.TempDir(), "commit.db") + "?_foreign_keys=on"
			db, err := sql.Open("sqlite3", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			observer, err := sql.Open("sqlite3", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer observer.Close()
			for _, query := range []string{
				`CREATE TABLE parents (id INTEGER PRIMARY KEY)`,
				`CREATE TABLE mutations (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED)`,
			} {
				if _, err = db.Exec(query); err != nil {
					t.Fatal(err)
				}
			}
			ctx, scope, root := NewRoot(t.Context(), "graph")
			buffer := root.NewBuffer(func(context.Context) (*sql.DB, error) { return db, nil }, nil,
				func(ctx context.Context, tx *sql.Tx, _ any) error {
					query := `INSERT INTO mutations(id) VALUES (1)`
					if name == "commit failure" {
						query = `INSERT INTO mutations(id, parent_id) VALUES (1, 99)`
					} else if name == "flush failure" {
						query = `INSERT INTO missing_table(id) VALUES (1)`
					}
					_, err := tx.ExecContext(ctx, query)
					return err
				})
			if err = buffer.Append(namedOperation("mutations")); err != nil {
				t.Fatal(err)
			}
			var calls []int
			for _, id := range []int{1, 2} {
				if err = scope.AfterCommit(func(ctx context.Context) {
					var count int
					if err := observer.QueryRowContext(ctx, `SELECT COUNT(*) FROM mutations`).Scan(&count); err != nil || count != 1 {
						t.Errorf("callback ran before commit: count=%d error=%v", count, err)
					}
					// Completion callbacks must not hold the flush mutex.
					if err := buffer.Flush(ctx, ""); !errors.Is(err, ErrCompleted) {
						t.Errorf("callback flush = %v, want ErrCompleted", err)
					}
					calls = append(calls, id)
				}); err != nil {
					t.Fatal(err)
				}
			}
			if name != "flush failure" {
				if err = buffer.Flush(ctx, ""); err != nil {
					t.Fatalf("pre-commit flush failed: %v", err)
				}
			}
			if len(calls) != 0 {
				t.Fatal("flushing sent a post-commit side effect")
			}
			var cause error
			if name == "later writer rejection" {
				cause = errors.New("creative writer rejected the save")
			}
			root.Seal()
			err = scope.Finish(ctx, cause)
			if (err == nil) != (name == "success") {
				t.Fatalf("Finish = %v", err)
			}
			wantCount := 0
			if name == "success" {
				wantCount = 1
				if !reflect.DeepEqual(calls, []int{1, 2}) {
					t.Fatalf("callbacks = %v, want [1 2]", calls)
				}
			} else if len(calls) != 0 {
				t.Fatalf("failed save ran callbacks: %v", calls)
			}
			var count int
			if err = observer.QueryRow(`SELECT COUNT(*) FROM mutations`).Scan(&count); err != nil || count != wantCount {
				t.Fatalf("persisted rows=%d, want=%d, error=%v", count, wantCount, err)
			}
			if err = scope.AfterCommit(func(context.Context) {}); !errors.Is(err, ErrCompleted) {
				t.Fatalf("late registration = %v", err)
			}
			if err = scope.Finish(ctx, nil); !errors.Is(err, ErrCompleted) {
				t.Fatalf("second Finish = %v", err)
			}
			if len(calls) > 2 {
				t.Fatalf("callbacks repeated: %v", calls)
			}
		})
	}
}

func TestAfterCommitDoesNotObserveExternallyOwnedTransactions(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	ctx, scope, _ := NewRoot(t.Context(), "external")
	called := false
	if err = scope.AfterCommit(func(context.Context) { called = true }); err != nil {
		t.Fatal(err)
	}
	if err = scope.AdoptTransaction(db, tx); err != nil {
		t.Fatal(err)
	}
	if err = scope.Finish(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("callback ran before caller-owned transaction committed")
	}
}
