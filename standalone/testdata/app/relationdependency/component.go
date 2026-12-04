package relationdependency

import (
	"context"
	"fmt"
	"reflect"

	"github.com/viant/xdatly"
	"github.com/viant/xdatly/handler"
)

type Components struct {
	Other xdatly.Component[Input, OtherOutput] `component:"Other,path=/unrelated-relations,method=GET,connector=main,view=other"`
	Read  xdatly.Component[Input, Output]      `component:"Read,path=/ordered-relations,method=GET,connector=main,view=parents"`
}

var LinkedType = reflect.TypeFor[Components]()

type Input struct{}

type Output struct {
	Rows []*Parent `parameter:"Rows,kind=output,in=view" view:"parents,table=records" json:"rows"`
}

type Parent struct {
	ID   int     `sqlx:"id" json:"id"`
	Wait []*Wait `view:"wait,table=relation_wait,publishParent=true" on:"ID:id=ID:id" json:"wait"`
	Rule []*Rule `view:"rule,table=relation_rule" on:"ID:id=ID:id" json:"rule"`
}

type Rule struct {
	ID int `sqlx:"id" json:"id"`
}

type Wait struct {
	ID int `sqlx:"id" json:"id"`
}

func (w *Wait) OnFetch(ctx context.Context) error {
	parent, ok := ctx.Value(reflect.TypeFor[*Parent]()).(*Parent)
	if !ok || len(parent.Rule) != 1 || parent.Rule[0].ID != w.ID {
		return fmt.Errorf("rule not attached")
	}
	sync := ctx.Value(handler.DataSyncKey).(*handler.DataSync)
	if sync.Get("Rule") != nil {
		return fmt.Errorf("rule not unlocked")
	}
	sync.Wait("Rule")
	return nil
}

type OtherOutput struct {
	Rows []*Rule `parameter:"Rows,kind=output,in=view" view:"other,table=records" json:"rows"`
}
