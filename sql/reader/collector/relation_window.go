package collector

import (
	"cmp"
	"context"
	"reflect"
	"sort"

	"github.com/viant/datly/data"
	"github.com/viant/xunsafe"
)

// RelationWindow is an invocation's validated child response window.
type RelationWindow struct {
	Limit  int
	Offset int
	Order  []RelationOrder
}

// RelationOrder addresses an admitted integer field in the compiled child row.
type RelationOrder struct {
	Index      []int
	Descending bool
}

func (r *Collector) applyRelationWindows(ctx context.Context, windows map[*data.View]RelationWindow) error {
	for _, child := range r.relations {
		if err := child.applyRelationWindows(ctx, windows); err != nil {
			return err
		}
		if window, ok := windows[child.View()]; ok {
			if err := child.presentRelationWindow(ctx, window); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Collector) presentRelationWindow(ctx context.Context, window RelationWindow) error {
	parent := r.parent
	field := r.relation.HolderField
	ptr := xunsafe.AsPointer(parent.DestPtr())
	for i := 0; i < parent.Len(); i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		row := xunsafe.AsPointer(parent.slice.ValuePointerAt(ptr, i))
		if row == nil {
			continue
		}
		values := reflect.NewAt(field.Type, field.ValuePointer(row)).Elem()
		if len(window.Order) > 0 && values.Len() > 1 {
			sort.SliceStable(values.Interface(), func(a, b int) bool {
				for _, term := range window.Order {
					left, right := values.Index(a), values.Index(b)
					if term.Descending {
						left, right = right, left
					}
					if comparison := compareRelationField(left, right, term.Index); comparison != 0 {
						return comparison < 0
					}
				}
				return false
			})
		}
		start := min(window.Offset, values.Len())
		end := values.Len()
		if window.Limit > 0 {
			end = start + min(window.Limit, end-start)
		}
		values.Set(values.Slice3(start, end, end))
	}
	return nil
}

func compareRelationField(left, right reflect.Value, index []int) int {
	left, right = relationOrderValue(left, index), relationOrderValue(right, index)
	switch {
	case !left.IsValid() && !right.IsValid():
		return 0
	case !left.IsValid():
		return -1
	case !right.IsValid():
		return 1
	}
	if left.Kind() >= reflect.Uint && left.Kind() <= reflect.Uint64 {
		return cmp.Compare(left.Uint(), right.Uint())
	}
	return cmp.Compare(left.Int(), right.Int())
}

func relationOrderValue(row reflect.Value, index []int) reflect.Value {
	if row.IsNil() {
		return reflect.Value{}
	}
	field, _ := row.Elem().FieldByIndexErr(index)
	return reflect.Indirect(field)
}
