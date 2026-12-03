package bodygraph

import (
	"testing"

	"github.com/viant/datly/spec"
)

func TestResolveOccurrenceKeepsPrivateBodiesOutOfHolderSelection(t *testing.T) {
	root := &spec.View{Key: spec.Key{Kind: spec.KindView, Name: "record"}, Name: "record"}
	body := spec.BindSource{Kind: "body", Name: "data"}
	private := &spec.Parameter{Name: "Submitted", Source: spec.BindSource{Kind: "body"}, Tag: `internal:"true"`}
	public := &spec.Parameter{Name: "Rows", Source: body}
	other := &spec.Parameter{Name: "Other", Source: body, Tag: `json:"-"`}
	component := &spec.Component{Name: "Implicit", RootView: root, Parameters: []*spec.Parameter{private, public}}
	if got, _, err := ResolveOccurrence(component, "Rows"); err != nil || got != root {
		t.Fatalf("public holder with private validation body: %v", err)
	}
	if _, _, err := ResolveOccurrence(component, "Submitted"); err == nil {
		t.Fatal("private body became the canonical holder")
	}
	component.Parameters = append(component.Parameters, other)
	if _, _, err := ResolveOccurrence(component, "Rows"); err == nil {
		t.Fatal("two public holders remained eligible")
	}
	component.Parameters = []*spec.Parameter{private}
	if _, _, err := ResolveOccurrence(component, "Implicit"); err == nil {
		t.Fatal("private-only body allowed the implicit holder")
	}
}

func TestResolveOccurrencePreservesNonleafOwnership(t *testing.T) {
	leaf := &spec.View{Key: spec.Key{Kind: spec.KindView, Name: "item"}, Name: "item"}
	owner := &spec.View{Key: spec.Key{Kind: spec.KindView, Name: "owner"}, Name: "owner", Relations: []*spec.Relation{{Name: "Items", Holder: "Items", View: leaf}}}
	c := &spec.Component{Name: "Rows", RootView: owner}
	got, graph, err := ResolveOccurrence(c, "Rows")
	if err != nil || got != owner || len(graph) != 1 || len(owner.Relations) != 1 {
		t.Fatalf("complete occurrence: %v %v", graph, err)
	}
	if _, _, err := ResolveBorrowed(c, "Rows"); err == nil {
		t.Fatal("generated owner admitted nonleaf")
	}
	got, graph, err = ResolveBorrowed(c, "Rows/Items")
	if err != nil || got != leaf || len(graph) != 2 {
		t.Fatalf("existing leaf: %v %v", graph, err)
	}
	for _, path := range []string{"Other", "Rows/Missing", "Rows/Items/Items"} {
		if _, _, err := ResolveOccurrence(c, path); err == nil {
			t.Fatalf("accepted invalid path %s", path)
		}
	}
	owner.Relations = append(owner.Relations, &spec.Relation{Name: "Duplicate", Holder: "Items", View: leaf})
	if _, _, err := ResolveOccurrence(c, "Rows/Items"); err == nil {
		t.Fatal("ambiguous occurrence accepted")
	}
	owner.Relations = []*spec.Relation{{Name: "Cycle", Holder: "Cycle", View: owner}}
	if _, _, err := ResolveOccurrence(c, "Rows/Cycle"); err == nil {
		t.Fatal("cyclic occurrence accepted")
	}
}
