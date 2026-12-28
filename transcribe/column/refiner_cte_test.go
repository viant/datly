package column

import (
	"testing"
	"testing/fstest"

	"github.com/viant/datly/internal/testharness"
	"github.com/viant/datly/spec"
)

// A reader may wrap a named SQL asset in a SELECT even when the asset
// already defines its own CTE scope. No CTE is a metadata lookup target.
const groupedCTE = `WITH totals AS (
    SELECT region, SUM(units) AS units FROM sales GROUP BY region
), visits AS (
    SELECT region, COUNT(*) AS n FROM impressions GROUP BY region
)
SELECT t.region, t.units, v.n, r.name
FROM totals t LEFT JOIN visits v ON t.region=v.region
LEFT JOIN regions r ON r.id=t.region`

func TestDirectSourceTableCTEScope(t *testing.T) {
	for _, tc := range []struct{ name, sql, want string }{
		{"joined aggregate", groupedCTE, ""},
		{"wrapped aggregate", "SELECT x.* FROM (" + groupedCTE + ") x", ""},
		{"two wrappers", "SELECT y.* FROM (SELECT x.* FROM (" + groupedCTE + ") x) y", ""},
		{"computed only", "SELECT x.* FROM (WITH totals AS (SELECT COUNT(*) AS n FROM sales) SELECT n FROM totals) x", ""},
		{"physical projection", "SELECT x.id FROM (WITH totals AS (SELECT s.id FROM sales s) SELECT t.id FROM totals t) x", "sales"},
		{"other branch", "SELECT x.* FROM (SELECT COUNT(*) AS n FROM totals) x JOIN (WITH totals AS (SELECT id FROM sales) SELECT id FROM totals) y ON x.n=y.id", "totals"},
		{"physical namesake", "SELECT x.* FROM (SELECT COUNT(*) AS n FROM totals) x", "totals"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := directSourceTable(tc.sql); got != tc.want {
				t.Fatalf("physical table = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRefinerEmbeddedCTEScope(t *testing.T) {
	h := testharness.NewSQLiteHarness(t)
	if err := h.ExecStatements(t.Context(),
		"CREATE TABLE sales(region INTEGER, units INTEGER)",
		"CREATE TABLE impressions(region INTEGER)",
		"CREATE TABLE regions(id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatal(err)
	}
	const token = "${embed:sql/grouped.sql}"
	const authored = "SELECT x.* FROM (" + token + ") x"
	view := &spec.View{Name: "Summary", Source: &spec.ViewSource{SQL: authored, Embeds: []*spec.EmbeddedSQLRef{{Path: "sql/grouped.sql", Raw: token}}}}
	// SQLite does not report a declared type for SUM and COUNT.
	for _, name := range []string{"units", "n"} {
		view.Columns = append(view.Columns, &spec.Column{Name: name, Source: name, ExplicitType: true, Type: spec.TypeRef{Name: "int"}})
	}
	component := &spec.Component{Settings: &spec.Settings{DefaultConnector: "main"}, RootView: view}
	resources := fstest.MapFS{"sql/grouped.sql": &fstest.MapFile{Data: []byte(groupedCTE)}}
	if err := New(Connections{"main": h.DB}).Refine(t.Context(), component, resources, nil); err != nil {
		t.Fatal(err)
	}
	if view.Source.Table != "" || view.Source.SQL != authored || len(view.Columns) != 4 || len(view.Source.Embeds) != 1 {
		t.Fatalf("unexpected metadata: %+v / %+v", view.Source, view.Columns)
	}
}
