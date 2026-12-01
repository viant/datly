package transcribe

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/bootstrap"
	"github.com/viant/datly/spec"
	"github.com/viant/datly/transcribe/generate"
)

func TestGeneratedSelectorRelationWindowRoundTrip(t *testing.T) {
	source := &Source{Name: "Records", Scope: "example.com/records", Text: `
#setting($_ = $route('/records','GET'))
#define($_ = $ChildLimit<int>(query/childLimit).Optional().QuerySelector('children','limit'))
#define($_ = $Data<?>(output/view))
SELECT records.*, children.*, type(records,'Record'), type(children,'Child'),
       set_limit(children,0), selector_window_after_relation(children,true)
FROM (SELECT CAST(ID AS int) AS ID FROM RECORDS) records
JOIN (SELECT CAST(ID AS int) AS ID, CAST(PARENT_ID AS int) AS PARENT_ID FROM CHILDREN) children
  ON children.PARENT_ID = records.ID`}
	compiled, err := NewCompiler().Compile(t.Context(), source)
	require.NoError(t, err)
	require.True(t, compiled.Component.RootView.Relations[0].View.Selector.WindowAfterRelation)
	generator := generate.New(generate.Input{Component: compiled.Component})
	_, err = generator.Generate(t.TempDir())
	require.NoError(t, err)
	input, err := generator.RuntimeInputType()
	require.NoError(t, err)
	output, err := generator.RuntimeOutputType()
	require.NoError(t, err)
	component := &spec.Component{Key: compiled.Component.Key, Name: compiled.Component.Name, Routes: compiled.Component.Routes}
	artifact, err := bootstrap.BuildArtifact(bootstrap.ArtifactInput{Component: component, InputType: input, OutputType: output, DirectViewField: "Data"})
	require.NoError(t, err)
	require.True(t, artifact.Reader.Root.Relations[0].Target.View.Spec.Selector.WindowAfterRelation)
}
