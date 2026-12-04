package exec

import (
	"context"
	"database/sql"

	"github.com/viant/xdatly/predicate"
)

// WarmupBoundaryPredicate supplies a physical restriction only while filling an indexed view.
// Bind the handler's trusted boundary reader here so regular reads never execute it.
type WarmupBoundaryPredicate interface {
	ComputeBoundary(context.Context, any, ...any) (*WarmupBoundary, error)
}

// WarmupBoundary identifies the complete index groups selected by the prequery.
// Its Criteria may prune partitions, but must retain all logically qualifying rows
// of each declared key. A known key with no result is a published empty group.
// Nil Keys publishes only complete groups present in the query result. A non-nil
// empty slice declares that no keys are covered. Uncovered groups miss.
type WarmupBoundary struct {
	Criteria    predicate.Criteria
	IndexColumn string
	Keys        []any
}

// PopulationIndexer is implemented by caches that can distinguish explicitly empty
// groups from groups outside a selectively published generation.
type PopulationIndexer interface {
	IndexByPopulation(context.Context, *sql.DB, string, string, []any, []any, ...any) (int, error)
}
