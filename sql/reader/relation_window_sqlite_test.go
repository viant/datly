package reader_test

import (
	"context"
	"reflect"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/internal/testharness/sqlite"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/datly/sql/reader"
	"github.com/viant/datly/sql/reader/compiler"
	xexec "github.com/viant/xdatly/exec"
	xmcp "github.com/viant/xdatly/handler/mcp"
	xstate "github.com/viant/xdatly/state"
)

type relationWindowChild struct {
	TenantID int `sqlx:"tenant_id" json:"-"`
	ParentID int `sqlx:"parent_id" json:"-"`
	ID       int `sqlx:"child_id" json:"id"`
	Status   int `sqlx:"-" json:"status"`
}

type relationWindowParent struct {
	TenantID int  `sqlx:"tenant_id"`
	ID       int  `sqlx:"id"`
	Assigned bool `sqlx:"-"`
	Children []*relationWindowChild
}

func (p *relationWindowParent) OnRelation(context.Context) {
	p.Assigned = len(p.Children) > 0
	if p.Assigned {
		sort.SliceStable(p.Children, func(i, j int) bool { return p.Children[i].ID < p.Children[j].ID })
		p.Children[len(p.Children)-1].Status = 1
	}
}

type relationWindowMCP struct{}

func (relationWindowMCP) Client() xmcp.Client { return nil }

func TestRelationWindowPreservesCompleteLifecycleSQLite(t *testing.T) {
	ctx := t.Context()
	db := sqlite.New(t)
	require.NoError(t, db.ExecStatements(ctx,
		`CREATE TABLE parents(tenant_id INTEGER,id INTEGER,visible INTEGER)`,
		`CREATE TABLE children(tenant_id INTEGER,parent_id INTEGER,child_id INTEGER,visible INTEGER)`,
		`INSERT INTO parents VALUES(7,1,1),(8,1,1),(9,1,0)`,
		`INSERT INTO children VALUES(7,1,10,1),(7,1,11,1),(7,1,19,0),(8,1,20,1),(8,1,21,1),(9,1,30,1)`))

	children := &spec.View{
		Name:   "children",
		Source: &spec.ViewSource{SQL: `SELECT tenant_id, parent_id, child_id FROM children WHERE visible = 1 ORDER BY child_id`},
		Selector: &spec.Selector{
			NoLimit: true, WindowAfterRelation: true, FieldSelection: spec.FieldSelectionOutputOnly,
			AllowOrderBy: true, AllowLimit: true, AllowOffset: true, AllowPage: true,
			OrderAliases: map[string]spec.FieldPath{"id": "child_id"},
		},
	}
	component := &spec.Component{RootView: &spec.View{
		Name:   "parents",
		Source: &spec.ViewSource{SQL: `SELECT tenant_id, id FROM parents WHERE visible = 1 ORDER BY tenant_id`},
		Relations: []*spec.Relation{{
			Name: "children", Holder: "Children", Cardinality: spec.CardinalityMany, View: children,
			On: []*spec.RelationLink{
				{ParentNamespace: "parents", ParentColumn: "tenant_id", ChildNamespace: "children", ChildColumn: "tenant_id"},
				{ParentNamespace: "parents", ParentColumn: "id", ChildNamespace: "children", ChildColumn: "parent_id"},
			},
		}},
	}}
	inputType, typ := reflect.TypeFor[struct{}](), reflect.TypeFor[[]*relationWindowParent]()
	plan, err := compiler.Compile(compiler.Input{Component: component, InputType: inputType, OutputType: typ, DirectViewType: typ})
	require.NoError(t, err)
	execution, err := reader.NewExecution(reader.Config{Component: component, InputType: inputType, OutputType: typ, Plan: plan, SQL: &dsql.SQLComponent{DB: db.DB}})
	require.NoError(t, err)

	for _, test := range []struct {
		name     string
		mcp      bool
		selector xstate.Selector
		ids      []int
		status   []int
	}{
		{name: "REST unselected", ids: []int{0, 1}, status: []int{0, 1}},
		{name: "MCP unselected", mcp: true, ids: []int{0, 1}, status: []int{0, 1}},
		{name: "REST query window", selector: xstate.Selector{Limit: 1}, ids: []int{0}, status: []int{1}},
		{name: "MCP first", mcp: true, selector: xstate.Selector{Limit: 1}, ids: []int{0}, status: []int{0}},
		{name: "MCP descending", mcp: true, selector: xstate.Selector{OrderBy: "id:desc", Limit: 1}, ids: []int{1}, status: []int{1}},
		{name: "MCP second", mcp: true, selector: xstate.Selector{OrderBy: "id:desc", Limit: 1, Page: 2}, ids: []int{0}, status: []int{0}},
		{name: "MCP empty offset", mcp: true, selector: xstate.Selector{Limit: 1, Offset: 2}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ec := xexec.New()
			readCtx := xexec.WithContext(ctx, ec)
			if test.mcp {
				readCtx = xmcp.WithContext(readCtx, relationWindowMCP{})
			}
			selectors := xstate.Selectors{&xstate.NamedSelector{Name: "children", Selector: test.selector}}
			result, err := execution.ReadResult(readCtx, &struct{}{}, sourceGuardBinder{selectors}, nil)
			require.NoError(t, err)
			rows := result.Data.([]*relationWindowParent)
			require.Len(t, rows, 2)
			for i, row := range rows {
				require.Equal(t, 7+i, row.TenantID)
				require.True(t, row.Assigned)
				require.Len(t, row.Children, len(test.ids))
				record, err := result.Projection.Row(i)
				require.NoError(t, err)
				for j, child := range row.Children {
					require.Equal(t, (i+1)*10+test.ids[j], child.ID)
					require.Equal(t, test.status[j], child.Status)
					require.Equal(t, 7+i, child.TenantID)
					selected, err := record.RelationRow("Children", j)
					require.NoError(t, err)
					require.True(t, selected.Fields().Has("ID"))
				}
			}
			count := 0
			for _, metric := range ec.Metrics {
				count += len(metric.Executions)
			}
			require.Equal(t, 2, count, "one root query plus one batched child query")
		})
	}
	t.Run("unlisted order", func(t *testing.T) {
		readCtx := xmcp.WithContext(ctx, relationWindowMCP{})
		selectors := xstate.Selectors{&xstate.NamedSelector{Name: "children", Selector: xstate.Selector{OrderBy: "tenant_id:asc"}}}
		_, err := execution.ReadResult(readCtx, &struct{}{}, sourceGuardBinder{selectors}, nil)
		require.ErrorContains(t, err, "not allowed")
	})
}
