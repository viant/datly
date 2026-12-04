package reader

import (
	"testing"

	dsql "github.com/viant/datly/sql"
	"github.com/viant/sqlparser"
	"github.com/viant/sqlx/metadata/database"
	"github.com/viant/sqlx/metadata/info"
)

func TestPhysicalIdentityRejectsPostgreSQLCaseDistinctName(t *testing.T) {
	// Unquoted Records resolves to records in PostgreSQL. A same-schema
	// case-distinct "Records" may represent a different physical relation.
	// Neither spelling is accepted by this proof's dialect gate.
	connection := dsql.Connection{Dialect: &info.Dialect{Product: database.Product{Name: "PostgreSQL"}}}
	for _, table := range []string{"Records", "records"} {
		if (&Service{}).provePhysicalIdentityAbsent(t.Context(), nil, connection, sqlparser.ColumnOrigin{Table: table, Column: "id"}, 99) {
			t.Fatalf("ambiguous PostgreSQL identifier %s obtained authority", table)
		}
	}
}
