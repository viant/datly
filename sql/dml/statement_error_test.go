package dml

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/internal/testharness"
)

func TestBufferedStatementFailureIdentity(t *testing.T) {
	const insert = "INSERT INTO records(id) VALUES (?)"
	const update = "UPDATE records SET id = ?"
	for _, arg := range []int{12, 24} {
		t.Run(fmt.Sprint(arg), func(t *testing.T) {
			h := testharness.NewSQLiteHarness(t)
			require.NoError(t, h.ExecStatements(t.Context(), "CREATE TABLE records(id INTEGER PRIMARY KEY)", "CREATE TRIGGER reject_update BEFORE UPDATE ON records BEGIN SELECT RAISE(ABORT,'rejected'); END"))
			data := NewData(h.DB)
			require.NoError(t, data.BeginInvocation())
			require.NoError(t, data.Execute(insert, 1))
			require.NoError(t, data.Execute(update, arg))
			require.NoError(t, data.Execute(insert, 2))
			err := data.Complete(t.Context(), nil)
			var failed *StatementError
			require.ErrorAs(t, err, &failed)
			require.True(t, failed.MatchesStatement(update))
			require.False(t, failed.MatchesStatement(insert))
			cause := errors.Unwrap(failed)
			require.ErrorIs(t, err, cause)
			require.Equal(t, cause.Error(), failed.Error())
			require.Equal(t, cause.Error(), fmt.Sprintf("%#v", failed))
			encoded, err := json.Marshal(failed)
			require.NoError(t, err)
			require.JSONEq(t, "{}", string(encoded))
			var count int
			require.NoError(t, h.DB.QueryRow("SELECT COUNT(*) FROM records").Scan(&count))
			require.Zero(t, count)
		})
	}
}

func TestStatementResultAssignmentFailureKeepsOwnError(t *testing.T) {
	h := testharness.NewSQLiteHarness(t)
	require.NoError(t, h.ExecStatements(t.Context(), "CREATE TABLE generated(id INTEGER PRIMARY KEY)"))
	data := NewData(h.DB)
	require.NoError(t, data.BeginInvocation())
	var id int8
	require.NoError(t, data.ExecuteWithResult("INSERT INTO generated(id) VALUES (?)", &id, 500))
	err := data.Complete(t.Context(), nil)
	require.Error(t, err)
	var failed *StatementError
	require.False(t, errors.As(err, &failed))
	require.Zero(t, id)
}

func BenchmarkStatementFailureIdentity(b *testing.B) {
	const template = "UPDATE children SET value = ? WHERE parent_id = ? AND (value IS NULL OR value <> ?)"
	cause := errors.New("rejected")
	b.ReportAllocs()
	for b.Loop() {
		if !newStatementError(template, cause).MatchesStatement(template) {
			b.Fatal("template mismatch")
		}
	}
}
