package companionchildpage

import "github.com/viant/xdatly"

type Input struct {
	ID int `parameter:"ID,kind=query,in=id,required=false"`
}
type Output struct {
	Data []*Row `parameter:"Data,kind=output,in=view" view:"rows,type=Row,limit=2" sql:"SELECT r.* FROM (SELECT id,label FROM records) r" json:"data"`
}
type Row struct {
	ID       int      `sqlx:"id" json:"id"`
	Label    string   `sqlx:"label" json:"label"`
	Children []*Child `json:"children" on:"ID:rows.id=ID:children.id" view:"children,type=Child,limit=1" sql:"SELECT children.id,children.label FROM records children"`
}
type Child struct {
	ID    int    `sqlx:"id" json:"id"`
	Label string `sqlx:"label" json:"label"`
}
type selectors struct {
	Page       int `parameter:"Page,kind=query,in=page,required=false" querySelector:"view=rows,property=page"`
	ChildPage  int `parameter:"ChildPage,kind=query,in=childPage,required=false" querySelector:"view=children,property=page"`
	ChildLimit int `parameter:"ChildLimit,kind=query,in=childLimit,required=false" querySelector:"view=children,property=limit"`
}
type Component struct {
	Contract xdatly.Component[Input, Output] `component:"ReadNestedPage,path=/nested-page,method=GET" ignoreEmptyQueryParameters:"false"`
}

func (Component) DatlyQuerySelectors() selectors { panic("metadata method must not be invoked") }

var Linked = new(Component)

type mcpOnlySelectors struct {
	Page         int      `parameter:"Page,kind=query,in=page,required=false" querySelector:"view=rows,property=page"`
	ChildPage    int      `parameter:"ChildPage,kind=query,in=childPage,required=false" querySelector:"view=children,property=page,transport=mcp"`
	ChildLimit   int      `parameter:"ChildLimit,kind=query,in=childLimit,required=false" querySelector:"view=children,property=limit,transport=mcp"`
	ChildOffset  int      `parameter:"ChildOffset,kind=query,in=childOffset,required=false" querySelector:"view=children,property=offset,transport=mcp"`
	ChildFields  []string `parameter:"ChildFields,kind=query,in=childFields,required=false" querySelector:"view=children,property=fields,transport=mcp"`
	ChildOrderBy []string `parameter:"ChildOrderBy,kind=query,in=childSort,required=false" querySelector:"view=children,property=orderBy,transport=mcp"`
}

type MCPOnlyComponent struct {
	Contract xdatly.Component[Input, Output] `component:"ReadMCPOnlyChild,path=/mcp-only-child,method=GET" ignoreEmptyQueryParameters:"false"`
}

func (MCPOnlyComponent) DatlyQuerySelectors() mcpOnlySelectors {
	panic("metadata method must not be invoked")
}

var MCPOnlyLinked = new(MCPOnlyComponent)
