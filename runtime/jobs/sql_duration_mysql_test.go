package jobs

import (
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	_ "github.com/viant/sqlx/metadata/product/mysql"
	xasync "github.com/viant/xdatly/async"
)

func TestJobDurationMySQL(t *testing.T) {
	dsn := os.Getenv("DATLY_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set DATLY_TEST_MYSQL_DSN to a disposable MySQL database with parseTime=true")
	}
	ctx := t.Context()
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	// Exercise the actual signed INT boundary without touching any application table.
	const ddl = `CREATE TEMPORARY TABLE duration_jobs (
		ID varchar(40) PRIMARY KEY, MatchKey text, Status varchar(40), Metrics text,
		Connector text, TableName text, TableDataset text, TableSchema text,
		CreateDisposition text, Template text, WriteDisposition text, Cache text,
		CacheKey text, CacheSet text, CacheNamespace text, Method text, URI text, State text,
		UserEmail text, UserID text, MainView text, Module text, Labels text, JobType text,
		EventURL text, Error text, CreationTime datetime(6), StartTime datetime(6),
		ExpiryTime datetime(6), EndTime datetime(6), WaitTimeInMcs %s NOT NULL,
		RuntimeInMcs %s NOT NULL, SQLQuery text, Deactivated tinyint(1))`
	const limit = math.MaxInt32 * time.Microsecond
	const wide = time.Duration(math.MaxInt64)
	for _, tc := range []struct {
		name                string
		waitType, runType   string
		waitLimit, runLimit time.Duration
		wait, run           time.Duration
		failure             error
	}{
		{"ordinary", "int", "int", limit, limit, time.Second, time.Minute, nil},
		{"boundary", "int", "int", limit, limit, limit, limit, nil},
		{"longQueue", "int", "int", limit, limit, limit + time.Microsecond, time.Second, nil},
		{"longRun", "int", "int", limit, limit, time.Minute, 2 * time.Hour, nil},
		{"longFailure", "int", "int", limit, limit, 3 * time.Hour, 4 * time.Hour, errors.New("execution failed")},
		{"wideWait", "bigint", "int", wide, limit, time.Hour, time.Hour, nil},
		{"wideRun", "int", "bigint", limit, wide, time.Hour, time.Hour, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := db.ExecContext(ctx, fmt.Sprintf(ddl, tc.waitType, tc.runType))
			require.NoError(t, err)
			defer db.ExecContext(ctx, "DROP TEMPORARY TABLE duration_jobs")
			store, err := NewSQLStore(ctx, SQLConfig{DB: db, Table: "duration_jobs", DisableTableCreation: true})
			require.NoError(t, err)
			created := time.Now().UTC().Truncate(time.Microsecond).Add(-tc.wait - tc.run)
			r := &Record{Job: xasync.Job{ID: tc.name, Status: xasync.StatusPending, Request: xasync.Request{Method: "GET", URI: "/jobs"}, CreationTime: created}}
			require.NoError(t, store.Create(ctx, r))
			start := created.Add(tc.wait)
			require.NoError(t, store.claim(ctx, r, start))
			running, err := store.Get(ctx, r.ID)
			require.NoError(t, err)
			require.Equal(t, int(tc.wait.Microseconds()), running.WaitTimeInMcs)
			running.finish(start.Add(tc.run), tc.failure, time.Hour, time.Minute)
			require.NoError(t, store.complete(ctx, running))
			var wait, run int64
			require.NoError(t, db.QueryRowContext(ctx, "SELECT WaitTimeInMcs, RuntimeInMcs FROM duration_jobs WHERE ID=?", r.ID).Scan(&wait, &run))
			require.Equal(t, min(tc.wait, tc.waitLimit).Microseconds(), wait)
			require.Equal(t, min(tc.run, tc.runLimit).Microseconds(), run)
			actual, err := store.Get(ctx, r.ID)
			require.NoError(t, err)
			require.Equal(t, running.Status, actual.Status)
			require.Equal(t, running.Error, actual.Error)
			require.Equal(t, int(tc.wait.Microseconds()), actual.WaitTimeInMcs)
			require.Equal(t, int(tc.run.Microseconds()), actual.RunTimeInMcs)
			require.Equal(t, tc.run, actual.EndTime.Sub(*actual.StartTime))
			require.ErrorIs(t, store.claim(ctx, r, start), ErrTransition)
		})
	}
}
