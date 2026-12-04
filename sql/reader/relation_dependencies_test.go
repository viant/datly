package reader

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/datly/data"
)

func TestCompileRelationDependenciesResolvesExactParentPath(t *testing.T) {
	link := func(holder string, target *ViewPlan) *RelationPlan {
		return &RelationPlan{Relation: &data.Relation{Holder: holder}, Target: target}
	}
	shared := &ViewPlan{Relations: []*RelationPlan{link("A", &ViewPlan{}), link("B", &ViewPlan{}), link("C", &ViewPlan{})}}
	root := &ViewPlan{Relations: []*RelationPlan{link("Left", shared), link("Right", shared)}}
	path := []string{"Left"}
	aAfterB := RelationDependency{ParentPath: path, Relation: "A", DependsOn: "B"}
	compiled, err := compileRelationDependencies(root, []RelationDependency{
		aAfterB, {ParentPath: path, Relation: "B", DependsOn: "C"},
	})
	require.NoError(t, err)
	path[0] = "Right"
	require.Nil(t, compiled.children["Right"], "a shared target plan does not inherit another path's edges")
	require.Equal(t, map[string][]string{"A": {"B"}, "B": {"C"}}, compiled.children["Left"].after)
	path[0] = "Left"

	for _, tc := range []struct {
		edge RelationDependency
		want string
	}{
		{aAfterB, "duplicate edge"},
		{RelationDependency{ParentPath: path, Relation: "C", DependsOn: "C"}, "cycle"},
		{RelationDependency{ParentPath: path, Relation: "C", DependsOn: "A"}, "cycle"},
		{RelationDependency{ParentPath: []string{"left"}, Relation: "A", DependsOn: "B"}, "unknown ordinary parent holder"},
		{RelationDependency{ParentPath: path, Relation: "a", DependsOn: "B"}, "unknown ordinary sibling holder"},
		{RelationDependency{ParentPath: path, Relation: "A", DependsOn: "Left"}, "unknown ordinary sibling holder"},
	} {
		edges := []RelationDependency{aAfterB, {ParentPath: path, Relation: "B", DependsOn: "C"}, tc.edge}
		_, err := compileRelationDependencies(root, edges)
		require.ErrorContains(t, err, tc.want)
	}
}

func TestRelationSchedulerChainsAndJoinsPrerequisites(t *testing.T) {
	scheduler := newRelationScheduler(t.Context(), 2)
	defer scheduler.Close()
	var a, b, c atomic.Bool
	work := []relationWork{
		{run: func(context.Context) error {
			if !b.Load() || !c.Load() {
				return errors.New("dependent started before its prerequisites finished")
			}
			a.Store(true)
			return nil
		}},
		{run: func(context.Context) error {
			if !c.Load() {
				return errors.New("second dependent started before the first prerequisite finished")
			}
			return nil
		}, finish: func(error) { b.Store(true) }},
		{finish: func(error) { c.Store(true) }},
	}
	require.NoError(t, scheduler.run(relationWorkGroup{
		work: work, edges: []relationEdge{{prerequisite: 1, dependent: 0}, {prerequisite: 2, dependent: 0}, {prerequisite: 2, dependent: 1}},
	}))
	require.True(t, a.Load())
}

func TestRelationSchedulerCancelsAndSkipsBlockedRelations(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	scheduler := newRelationScheduler(ctx, 1)
	defer scheduler.Close()
	var skipped, finished, ran atomic.Int32
	work := []relationWork{
		{run: func(context.Context) error { ran.Add(1); return nil }, skip: func() { skipped.Add(1) }},
		{run: func(context.Context) error { ran.Add(1); return nil }, skip: func() { skipped.Add(1) }},
		{run: func(context.Context) error { cancel(); return nil }, finish: func(error) { finished.Add(1) }},
	}
	require.ErrorIs(t, scheduler.run(relationWorkGroup{
		work: work, edges: []relationEdge{{prerequisite: 1, dependent: 0}, {prerequisite: 2, dependent: 1}},
	}), context.Canceled)
	require.Zero(t, ran.Load())
	require.EqualValues(t, 2, skipped.Load())
	require.EqualValues(t, 1, finished.Load())
}

func TestRelationSchedulerStartsUnrelatedWorkWhileDependentIsBlocked(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	scheduler := newRelationScheduler(ctx, 2)
	defer scheduler.Close()
	unrelated := make(chan struct{})
	var prerequisiteFinished atomic.Bool
	work := []relationWork{{
		run: func(context.Context) error {
			if !prerequisiteFinished.Load() {
				return errors.New("dependent started before prerequisite cleanup")
			}
			return nil
		},
	}, {
		run: func(ctx context.Context) error {
			select {
			case <-unrelated:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		finish: func(error) { prerequisiteFinished.Store(true) },
	}, {
		run: func(context.Context) error { close(unrelated); return nil },
	}}
	require.NoError(t, scheduler.run(relationWorkGroup{work: work, edges: []relationEdge{{prerequisite: 1, dependent: 0}}}))
}
