package column

import (
	"fmt"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/spec"
)

func TestStaticConditionalProjectionPreservesEmbeddedSQL(t *testing.T) {
	for _, query := range []string{
		"SELECT id, name FROM records WHERE 1=1 #if($ID) AND id=$ID #end",
		"SELECT id, name FROM records #if($IncludeArchive) UNION ALL SELECT id, name FROM archived #end",
		"SELECT r.id, r.name FROM records r #if($Join) JOIN labels l ON l.id=r.id #end",
	} {
		component := &spec.Component{RootView: &spec.View{Name: "Records", Namespace: "r", Source: &spec.ViewSource{URI: "sql/records.sql"}, Columns: []*spec.Column{{Name: "id", Source: "id", Type: spec.TypeRef{Name: "int"}, ExplicitType: true}}}}
		files := fstest.MapFS{"sql/records.sql": &fstest.MapFile{Data: []byte(query)}}
		require.NoError(t, New(Connections{}).ValidateSourceProjections(component, files), query)
		require.Equal(t, "sql/records.sql", component.RootView.Source.URI)
		require.Empty(t, component.RootView.Source.SQL)
		require.Equal(t, query, string(files["sql/records.sql"].Data))
	}
}
func TestStaticConditionalProjectionUsesRepresentative(t *testing.T) {
	component := &spec.Component{RootView: &spec.View{Name: "Records", Namespace: "r", Source: &spec.ViewSource{SQL: "SELECT #if($Flag) id #else name #end FROM records"}, Columns: []*spec.Column{{Name: "id", Source: "id", Type: spec.TypeRef{Name: "int"}, ExplicitType: true}}}}
	require.NoError(t, New(Connections{}).ValidateSourceProjections(component, nil))
	component.RootView.Columns[0].Name = "absent"
	component.RootView.Columns[0].Source = "absent"
	require.Error(t, New(Connections{}).ValidateSourceProjections(component, nil))
}

func TestStaticProjectionWithManyIndependentConditions(t *testing.T) {
	var query strings.Builder
	query.WriteString("SELECT id FROM records WHERE 1=1")
	for index := 0; index < 20; index++ {
		fmt.Fprintf(&query, " #if($Flag%d) AND col%d = 1 #end", index, index)
	}
	sql := query.String()
	component := &spec.Component{RootView: &spec.View{Name: "Records", Namespace: "r", Source: &spec.ViewSource{SQL: sql}, Columns: []*spec.Column{{Name: "id", Source: "id", Type: spec.TypeRef{Name: "int"}, ExplicitType: true}}}}
	require.NoError(t, New(Connections{}).ValidateSourceProjections(component, nil))
	require.Equal(t, sql, component.RootView.Source.SQL)
}

func TestStaticProjectionPreservesLineageDecisions(t *testing.T) {
	type useCase struct {
		name, sql, table, column, tag, failure string
	}
	for _, tc := range []useCase{
		{name: "dialect expression with known output", sql: "SELECT id FROM records WHERE @i = 1", column: "id"},
		{name: "explicit table needs lineage", sql: "SELECT id FROM records WHERE @i = 1", table: "records", column: "id", failure: "parse table projection lineage"},
		{name: "rejected template", sql: "SELECT id FROM records WHERE id = $Unsafe.Id", column: "id", failure: "Unsafe"},
		{name: "physical wildcard", sql: "SELECT r.* FROM records r", column: "id", failure: "requires column discovery"},
		{name: "duplicate", sql: "SELECT id, other AS id FROM records", column: "id", failure: "duplicate output column"},
		{name: "predicate with alias", sql: "SELECT r.id AS recordId FROM records r " + staticWhere, column: "id", tag: `sqlx:"id|recordId"`},
		{name: "computed alias", sql: "SELECT r.id+1 AS recordId FROM records r " + staticWhere, column: "id", tag: `sqlx:"id|recordId"`, failure: "absent"},
		{name: "derived wildcard", sql: "SELECT d.* FROM (SELECT r.id FROM records r WHERE r.id=$ID) d", column: "id"},
		{name: "cte", sql: "WITH q AS (SELECT id FROM records WHERE id=$ID) SELECT q.id FROM q", column: "id"},
		{name: "union cannot establish a physical alias", sql: "SELECT id AS recordId FROM records WHERE id=$ID UNION ALL SELECT id FROM archive", column: "id", tag: `sqlx:"id|recordId"`, failure: "absent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &spec.ViewSource{SQL: tc.sql, Table: tc.table}
			component := &spec.Component{RootView: &spec.View{
				Name: "Records", Namespace: "r", Source: source,
				Columns: []*spec.Column{{Name: tc.column, Source: tc.column, ExplicitType: true, Tag: tc.tag, Type: spec.TypeRef{Name: "int"}}},
			}}
			err := New(Connections{}).ValidateSourceProjections(component, nil)
			if tc.failure == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.failure)
			}
			require.Equal(t, tc.sql, source.SQL)
			require.Equal(t, tc.table, source.Table)
		})
	}
}
