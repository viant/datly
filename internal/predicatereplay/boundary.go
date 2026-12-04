package predicatereplay

import (
	"context"
	"fmt"
	"reflect"
	"sync"

	"github.com/viant/datly/exec"
)

// Fill owns prequery results for the lifetime of one view, case and index.
type Fill struct {
	column    string
	providers sync.Map
}

func NewFill(column string) *Fill { return &Fill{column: column} }

// Resolve evaluates a declaration once across repeated expansions and physical partitions.
func ResolveBoundary(ctx context.Context, occurrence any, compute func() (*exec.WarmupBoundary, error)) (*exec.WarmupBoundary, error) {
	s, _ := ctx.Value(key{}).(*State)
	if s == nil || s.fill == nil {
		return nil, fmt.Errorf("boundary predicate outside cache population")
	}
	once, _ := s.fill.providers.LoadOrStore(occurrence, sync.OnceValues(compute))
	return once.(func() (*exec.WarmupBoundary, error))()
}

// CaptureFill scopes boundary discovery to the SQL program rendering one physical fill.
func (f *Fill) Capture(ctx context.Context) (context.Context, *State) {
	ctx, s := Capture(ctx)
	s.fill = f
	return ctx, s
}

// Identity replays the regular predicates without invoking their handlers a second time.
func (s *State) Identity(ctx context.Context) context.Context {
	return context.WithValue(ctx, key{}, &State{owner: s.owner, entries: s.entries, positions: map[any]int{}, replay: true, fillIdentity: true})
}

func RecordBoundary(ctx context.Context, b *exec.WarmupBoundary) error {
	s, _ := ctx.Value(key{}).(*State)
	if s == nil || s.fill == nil || s.fill.column == "" || b == nil || b.IndexColumn != s.fill.column {
		return fmt.Errorf("warmup boundary must supply coverage for the selected index")
	}
	if s.coverage != nil && !reflect.DeepEqual(s.coverage.Keys, b.Keys) {
		return fmt.Errorf("warmup boundary predicates disagree on index coverage")
	}
	s.coverage = b
	return nil
}

func (s *State) Coverage() *exec.WarmupBoundary { return s.coverage }
