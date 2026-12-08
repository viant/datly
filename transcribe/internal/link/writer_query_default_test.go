package link

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/spec"
	"github.com/viant/datly/transcribe/dql"
)

func TestWriterQueryDefaultRegeneration(t *testing.T) {
	parse := func(declarations string) *spec.Component {
		t.Helper()
		component, err := dql.ParsePreparedComponentSource("example.com/orders", "Orders", dql.PrepareSource(
			"#setting($_ = $route('/orders','PATCH'))\n"+declarations+"\nSELECT 1"))
		require.NoError(t, err)
		return component
	}
	const flag = "#define($_ = $Replace<*bool>(query/replace)"
	const inherited = "\n#define($_ = $PageSize<int>(query/pageSize).Optional().Value('25'))"
	enabled, disabled := "true", "false"
	linked := parse(flag + ".Optional().Value('true'))" + inherited)
	linked.Settings = &spec.Settings{Mutation: "patch"}
	for _, tc := range []struct {
		name        string
		declaration string
		want        *string
	}{
		{"remove", ".Optional())", nil},
		{"implicit optional", ")", nil},
		{"required", ".Required())", &enabled},
		{"retain", ".Optional().Value('true'))", &enabled},
		{"replace", ".Optional().Value('false'))", &disabled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			authored := parse(flag + tc.declaration)
			loader := Loader{PackageComponent: linked, AuthoredComponent: authored, DQLAuthored: true}
			for pass := 0; pass < 2; pass++ {
				result, err := loader.Load()
				require.NoError(t, err)
				require.Len(t, result.Parameters, 2)
				require.Equal(t, tc.want, result.Parameters[0].Value)
				require.Equal(t, "25", *result.Parameters[1].Value)
				loader.PackageComponent = result
			}
			require.Equal(t, enabled, *linked.Parameters[0].Value)
		})
	}

	t.Run("separate Go value tag", func(t *testing.T) {
		base := linked.Clone()
		base.Parameters[0].Tag = `value:"true" mcp:"-" json:"replace,omitempty"`
		loader := Loader{PackageComponent: base, AuthoredComponent: parse(flag + ".Optional())"), DQLAuthored: true}
		got, err := loader.Load()
		require.NoError(t, err)
		require.Nil(t, got.Parameters[0].Value)
		tag := reflect.StructTag(got.Parameters[0].Tag)
		_, hasDefault := tag.Lookup("value")
		require.False(t, hasDefault)
		require.Equal(t, "-", tag.Get("mcp"))
		require.Equal(t, "replace,omitempty", tag.Get("json"))
	})

	t.Run("reader and package-only defaults", func(t *testing.T) {
		reader := linked.Clone()
		reader.Settings.Mutation = ""
		for _, loader := range []Loader{
			{PackageComponent: reader, AuthoredComponent: parse(flag + ".Optional())"), DQLAuthored: true},
			{PackageComponent: linked},
		} {
			got, err := loader.Load()
			require.NoError(t, err)
			require.Equal(t, &enabled, got.Parameters[0].Value)
		}
	})
}
