package tool

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/bindly"
	bindstate "github.com/viant/bindly/state"
	"github.com/viant/datly/spec"
	"github.com/xeipuuv/gojsonschema"
)

func TestOpenWrapperDiscoveryAndBinding(t *testing.T) {
	type rootInput struct {
		Body []int `jsonx:"wrapper=ids,wrapperUnknown=ignore"`
	}
	type nestedPayload struct {
		IDs []int `json:"ids" jsonx:"wrapper=ids,wrapperUnknown=ignore"`
	}
	type nestedInput struct {
		Body nestedPayload
	}
	injector, err := bindly.NewInjector()
	require.NoError(t, err)
	for _, shape := range []struct {
		name       string
		inputType  reflect.Type
		argsFormat string
	}{
		{"root", reflect.TypeFor[rootInput](), `{"body":%s}`},
		{"nested", reflect.TypeFor[nestedInput](), `{"body":{"ids":%s}}`},
	} {
		contract := testRouteContract(t, shape.inputType, []bindly.BindingSpec{
			{Path: "Body", Name: "Body", Location: bindstate.Location{Kind: "body"}},
		})
		for _, hostStrict := range []bool{false, true} {
			compiler := NewCompiler(WithStrictArguments(hostStrict))
			opposite := !hostStrict
			for _, policy := range []struct {
				override *bool
				strict   bool
			}{
				{nil, hostStrict},
				{&opposite, opposite},
			} {
				name := fmt.Sprintf("%s/host_strict=%t/route_override=%t", shape.name, hostStrict, policy.override != nil)
				t.Run(name, func(t *testing.T) {
					plan, err := compiler.Compile(Input{Contract: contract, Exposure: &spec.MCPExposure{
						Kind: spec.MCPExposureTool, Name: "ids", StrictArguments: policy.override,
					}})
					require.NoError(t, err)
					validator, err := gojsonschema.NewSchema(gojsonschema.NewGoLoader(plan.Metadata().InputSchema))
					require.NoError(t, err)
					for _, tc := range []struct {
						name    string
						wrapper string
						want    []int
						valid   bool
					}{
						{"bare_array", `[1]`, []int{1}, true},
						{"wrapped", `{"ids":[1]}`, []int{1}, true},
						{"empty_array", `{"ids":[]}`, []int{}, true},
						{"extras", `{"ids":[1],"extra":2}`, []int{1}, !policy.strict},
						{"unknown_only", `{"extra":[1]}`, nil, false},
						{"missing_ids", `{}`, nil, false},
						{"null_ids", `{"ids":null}`, nil, false},
						{"malformed_ids", `{"ids":"bad"}`, nil, false},
					} {
						t.Run(tc.name, func(t *testing.T) {
							raw := fmt.Sprintf(shape.argsFormat, tc.wrapper)
							result, err := validator.Validate(gojsonschema.NewStringLoader(raw))
							require.NoError(t, err)
							require.Equal(t, tc.valid, result.Valid(), "%v", result.Errors())
							var args map[string]any
							require.NoError(t, json.Unmarshal([]byte(raw), &args))
							scope, err := plan.Scope(args)
							require.NoError(t, err)
							defer scope.Close()
							bound, err := injector.ForScope(scope.Providers()...)
							require.NoError(t, err)
							actual := reflect.New(shape.inputType)
							err = bound.Bind(t.Context(), actual.Interface(), bindly.WithPlan(contract.Plan()))
							if !tc.valid {
								require.Error(t, err)
								return
							}
							require.NoError(t, err)
							body := actual.Elem().FieldByName("Body")
							if body.Kind() == reflect.Struct {
								body = body.FieldByName("IDs")
							}
							require.Equal(t, tc.want, body.Interface())
						})
					}
				})
			}
		}
	}
}
