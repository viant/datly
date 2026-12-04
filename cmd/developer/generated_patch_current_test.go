package developer

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/internal/testharness"
)

func TestTranscribePatchRegeneratesSynthesizedCurrent(t *testing.T) {
	root := t.TempDir()
	(testharness.GeneratedModule{Path: "example.com/app"}).Write(t, root)
	src := filepath.Join(root, "source")
	require.NoError(t, os.Mkdir(src, 0700))
	const dql = `#package('example.com/app/api/widgets')
#setting($_ = $connector('main'))
#setting($_ = $route('/widgets','PATCH'))
#setting($_ = $input_type('UpdateWidgetInput'))
#setting($_ = $output_type('UpdateWidgetOutput'))
#define($_ = $Widget<*Widget>(body/Widget).Required())
#define($_ = $Data<*Widget>(output/body))
SELECT w.id, w.version, type(w,'Widget'),
       concurrency_token(w.version), tag(w.id,'sqlx:"id,primaryKey"'),
       cast(w.id AS string), cast(w.version AS int)
FROM widgets w
`
	require.NoError(t, os.WriteFile(filepath.Join(src, "update_widget.dql"), []byte(dql), 0600))
	run := func() (int, string) {
		var result, diagnostic bytes.Buffer
		status := Run(t.Context(), []string{"transcribe", "patch", "-dir", root, "example.com/app/source"}, &result, &diagnostic)
		return status, diagnostic.String()
	}
	status, message := run()
	require.Zero(t, status, message)
	views := filepath.Join(root, "api", "widgets", "views.go")
	first, err := os.ReadFile(views)
	require.NoError(t, err)
	require.Contains(t, string(first), "type CurrentUpdateWidgetView struct")
	status, message = run()
	require.Zero(t, status, message)
	second, err := os.ReadFile(views)
	require.NoError(t, err)
	require.Equal(t, first, second)

	// The same declarations owned by application source remain protected.
	var authored []string
	for _, line := range strings.Split(string(first), "\n") {
		if strings.HasPrefix(line, "//") && strings.Contains(line, "generated") {
			continue
		}
		authored = append(authored, line)
	}
	content := []byte(strings.Join(authored, "\n"))
	require.NoError(t, os.WriteFile(views, content, 0600))
	status, message = run()
	require.NotZero(t, status, message)
	after, err := os.ReadFile(views)
	require.NoError(t, err)
	require.Equal(t, content, after)
}
