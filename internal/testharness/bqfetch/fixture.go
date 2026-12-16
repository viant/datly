// Package bqfetch serves a single paginated BigQuery result to the native driver.
package bqfetch

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	_ "github.com/viant/bigquery"
	_ "github.com/viant/sqlx/metadata/product/bigquery"
)

type Fixture struct {
	DB      *sql.DB
	mu      sync.Mutex
	queries []string
	pages   []string
}

func New(t *testing.T) *Fixture {
	f := &Fixture{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start, end := 0, 1
		extra := ""
		switch r.Method {
		case http.MethodPost:
			var q struct {
				Query           string
				QueryParameters json.RawMessage
			}
			if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
				t.Error(err)
				http.Error(w, "invalid query", 400)
				return
			}
			f.mu.Lock()
			f.queries = append(f.queries, q.Query+" "+string(q.QueryParameters))
			f.mu.Unlock()
			extra = `"jobReference":{"projectId":"p","jobId":"j"},"pageToken":"next",`
		case http.MethodGet:
			page := r.URL.Query().Get("pageToken")
			if page == "next" {
				start, end = 1, 9
			} else {
				start, _ = strconv.Atoi(r.URL.Query().Get("startIndex"))
				count, _ := strconv.Atoi(r.URL.Query().Get("maxResults"))
				end = start + count
				if start < 1 || end > 9 || count <= 0 {
					http.Error(w, "invalid range", 400)
					return
				}
				page = fmt.Sprintf("%d:%d", start, count)
			}
			f.mu.Lock()
			f.pages = append(f.pages, page)
			f.mu.Unlock()
		default:
			http.Error(w, "unexpected request", 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{%s"jobComplete":true,"schema":{"fields":[{"name":"id","type":"INTEGER","mode":"REQUIRED"},{"name":"seq","type":"INTEGER","mode":"REQUIRED"}]},"totalRows":"9","rows":[`, extra)
		for i := start; i < end; i++ {
			if i > start {
				fmt.Fprint(w, ",")
			}
			fmt.Fprintf(w, `{"f":[{"v":"7"},{"v":"%d"}]}`, i)
		}
		fmt.Fprint(w, "]}")
	}))
	t.Cleanup(server.Close)
	db, err := sql.Open("bigquery", "bigquery://p/d?emulator=true&queryMode=sync&endpoint="+url.QueryEscape(server.URL+"/"))
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	f.DB = db
	return f
}

// Take returns and clears the observed queries (including parameters) and page requests.
func (f *Fixture) Take() (queries, pages []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	queries, pages = f.queries, f.pages
	f.queries, f.pages = nil, nil
	slices.Sort(pages)
	return
}
