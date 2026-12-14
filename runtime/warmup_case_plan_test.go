package runtime

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
)

func TestWarmupSelectBudgetedOccurrences(t *testing.T) {
	ctx := context.Background()
	rt, target, _ := newPluralWarmupRuntime(t, ctx, &spec.CacheSettings{Warmup: &spec.CacheWarmupSettings{IndexColumn: "campaign_id", IndexParameter: "CampaignID"}}, nil)
	op, err := rt.NewWarmup(target)
	require.NoError(t, err)
	set := func(advertiser, campaign, field string) *spec.CacheWarmupCase {
		return &spec.CacheWarmupCase{Set: []*spec.CacheWarmupParam{
			{Name: "AdvertiserID", Values: []string{advertiser}, ExcludeDefault: true},
			{Name: "CampaignID", Values: []string{campaign}, ExcludeDefault: true},
		}, FieldNames: []string{field}}
	}
	sets := []*spec.CacheWarmupCase{set("1", "8", "id"), set("1", "8", "name"), set("2", "9", "id")}
	max := 1
	op.targets = []dexec.ReaderWarmupTarget{
		{View: "first", Settings: &spec.CacheWarmupSettings{Name: "shared", Cases: sets, MaxCases: &max}},
		{View: "second", Settings: &spec.CacheWarmupSettings{Name: "shared", Cases: sets}},
	}
	all := WarmupCaseSelector{Warmup: "shared"}
	selected, err := op.SelectCases(ctx, []WarmupCaseSelector{all, all})
	require.NoError(t, err)
	n, err := selected.PlannedCases()
	require.NoError(t, err)
	require.Equal(t, 4, n)
	require.Equal(t, []string{"name"}, selected.plan.cases[2].item.FieldNames)
	both := WarmupCaseSelector{Warmup: "shared", Values: map[string][]string{"AdvertiserID": {"1", "2"}, "CampaignID": {"8", "9"}}}
	selected, err = op.SelectCases(ctx, []WarmupCaseSelector{both})
	require.NoError(t, err)
	require.Len(t, selected.plan.cases, 4)
	late := WarmupCaseSelector{Warmup: "shared", Values: map[string][]string{"CampaignID": {"9"}}}
	selected, err = op.SelectCases(ctx, []WarmupCaseSelector{late})
	require.NoError(t, err)
	require.Len(t, selected.plan.cases, 1)
	require.Equal(t, "second", selected.plan.cases[0].target.View)
	bad := WarmupCaseSelector{Values: map[string][]string{"AdvertiserID": {"1", "2"}, "CampaignID": {"8"}}}
	_, err = op.SelectCases(ctx, []WarmupCaseSelector{bad, all})
	require.ErrorIs(t, err, ErrWarmupSelection)
	op.targets = op.targets[:1]
	_, err = op.SelectCases(ctx, []WarmupCaseSelector{late})
	require.ErrorIs(t, err, ErrWarmupSelection)
	op.targets[0].View = ""
	op.targets[0].Settings.IndexMeta = true
	root := op.registered.Component.RootView.Clone()
	root.Relations = []*spec.Relation{{Kind: spec.RelationKindDerived}}
	op.registered.Component.RootView = root
	_, err = op.SelectCases(ctx, []WarmupCaseSelector{all})
	require.ErrorIs(t, err, ErrWarmupSelection)
}
