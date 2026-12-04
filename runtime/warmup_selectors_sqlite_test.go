package runtime

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/bindly/locator"
	"github.com/viant/datly/bootstrap"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/internal/testharness/sqlite"
	"github.com/viant/datly/runtime/handler/provider"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/xdatly/handler"
	"github.com/viant/xdatly/state"
)

func TestAuthoredSelectorCasesWarmTheirSelectedSource(t *testing.T) {
	type input struct{ Selection state.Selectors }
	type row struct {
		ID     int `sqlx:"id"`
		Amount int `sqlx:"amount"`
	}
	type output struct{ Rows []row }
	const query = `SELECT f.id, f.amount FROM (
#set($withAmount = false)
#foreach($view in $Selection)
 #foreach($field in $view.Fields)
  #if($field == "amount")
   #set($withAmount = true)
  #end
 #end
#end
#if($withAmount)
SELECT id,amount FROM amounts
#else
SELECT id,0 AS amount FROM records
#end
) f`
	for _, tc := range []struct {
		name    string
		values  []string
		invalid bool
	}{
		{"two_shapes", []string{`[{"Name":"records","Fields":["id"]}]`, `[{"Name":"records","Fields":["id","amount"]}]`}, false},
		{"malformed_selector", []string{"["}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			h := sqlite.New(t)
			require.NoError(t, h.ExecStatements(ctx, "CREATE TABLE records(id INTEGER)", "INSERT INTO records VALUES(11)", "CREATE TABLE amounts(id INTEGER,amount INTEGER)", "INSERT INTO amounts VALUES(22,42)"))
			component := &spec.Component{Key: spec.Key{Kind: spec.KindComponent, Name: "ShapedRecords"}, Routes: []*spec.Route{{Method: "GET", Path: "/records"}},
				Settings:   &spec.Settings{Cache: &spec.CacheSettings{Enabled: true, Location: t.TempDir(), TTL: "1m", Warmup: &spec.CacheWarmupSettings{Cases: []*spec.CacheWarmupCase{{Set: []*spec.CacheWarmupParam{{Name: "Selection", Values: tc.values, ExcludeDefault: true}}}}}}},
				Parameters: []*spec.Parameter{{Name: "Selection", Source: spec.BindSource{Kind: "selectors"}}, {Name: "Rows", Source: spec.BindSource{Kind: "output", Name: "view"}}},
				RootView:   &spec.View{Name: "records", Selector: &spec.Selector{AllowFields: true}, Columns: []*spec.Column{{Name: "ID", Source: "id"}, {Name: "Amount", Source: "amount"}}, Source: &spec.ViewSource{SQL: query}}}
			artifact, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{Component: component, InputType: reflect.TypeFor[input](), OutputType: reflect.TypeFor[output](), DirectViewField: "Rows"})
			require.NoError(t, err)
			reader, err := artifact.ReaderCompilation().NewExecution(bootstrap.ReaderRuntimeConfig{SQL: &dsql.SQLComponent{DB: h.DB}})
			require.NoError(t, err)
			rt, err := NewRuntime([]*registry.RegisteredComponent{{Component: artifact.Component, Input: artifact.Input, OutputType: reflect.TypeFor[output](), Reader: reader}})
			require.NoError(t, err)
			target := dexec.ComponentTarget{Component: component.Key, Route: spec.RouteRef{Method: "GET", Path: "/records"}}
			op, err := rt.NewWarmup(target)
			require.NoError(t, err)
			plan, err := op.Prepare(ctx)
			if tc.invalid {
				var syntax *json.SyntaxError
				require.ErrorAs(t, err, &syntax)
				require.Nil(t, plan)
				return
			}
			require.NoError(t, err)
			n, err := plan.Run(ctx)
			require.NoError(t, err)
			require.Positive(t, n)
			require.NoError(t, h.ExecStatements(ctx, "DROP TABLE records", "DROP TABLE amounts"))
			for _, read := range []struct {
				fields []string
				want   row
			}{{[]string{"id"}, row{ID: 11}}, {[]string{"id", "amount"}, row{ID: 22, Amount: 42}}, {[]string{"id"}, row{ID: 11}}} {
				selectors := state.Selectors{&state.NamedSelector{Name: "records", Selector: state.Selector{Fields: read.fields}}}
				got, err := rt.InvokeComponent(ctx, dexec.ComponentRequest{Target: target, Providers: []locator.Provider{provider.Static(handler.SelectorsKey, selectors)}, ReaderOptions: &dexec.ReaderOptions{CacheOnly: true}})
				require.NoError(t, err)
				require.Equal(t, []row{read.want}, got.(*output).Rows)
			}
		})
	}
}
