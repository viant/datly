package link

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/spec"
	"github.com/viant/datly/transcribe/dql"
)

func TestAuthoredNestedWireSchemasReplaceLinkedMetadata(t *testing.T) {
	const source = `#setting($_ = $route('/campaigns','PATCH'))
#define($_ = $Campaigns<[]*Campaign>(body/data).Optional().WithTag('wireSchemas:"{\"Campaigns\":{\"items\":{\"anyOf\":[{\"requiredFields\":[\"id\"]},{\"requiredFields\":[\"iabCategoryToAdd\"]}]}}}"'))
SELECT 1`
	component, err := dql.ParsePreparedComponentSource("example.com/campaigns", "Campaigns", dql.PrepareSource(source))
	require.NoError(t, err)
	require.Len(t, component.Parameters, 1)
	base := component.Parameters[0].Clone()
	base.WireSchemas = map[string]*spec.WireSchema{"Campaigns": {Items: &spec.WireSchema{AnyOf: []*spec.WireSchema{{RequiredFields: []string{"id"}}}}}}
	merged, err := (&Loader{}).mergeParams([]*spec.Parameter{base}, component.Parameters)
	require.NoError(t, err)
	require.Len(t, merged, 1)
	require.Nil(t, merged[0].WireSchemas, "linked metadata would override the authored tag at generation")
	require.Contains(t, reflect.StructTag(merged[0].Tag).Get("wireSchemas"), "iabCategoryToAdd")
	require.Len(t, base.WireSchemas["Campaigns"].Items.AnyOf, 1)
}
