package template

import (
	"fmt"
	"reflect"

	"github.com/viant/sqlparser"
	"github.com/viant/velty/ast"
	"github.com/viant/velty/ast/expr"
	veltyparser "github.com/viant/velty/parser"
)

// AuthoredOrder is the compiled declaration of a private MCP sort expression.
type AuthoredOrder struct {
	Column       string
	Replacement  string
	TieBreaker   string
	TieDirection string
}

func compileAuthoredOrders(spans map[ast.Node]veltyparser.NodeSpan) (map[AuthoredOrder]struct{}, error) {
	var result map[AuthoredOrder]struct{}
	for node := range spans {
		root, ok := node.(*expr.Select)
		if !ok || root.ID != viewVariable {
			continue
		}
		method, ok := root.X.(*expr.Select)
		if !ok || method.ID != "WhenMCPSortedByUsing" {
			continue
		}
		call, ok := method.X.(*expr.Call)
		if !ok || len(call.Args) != 4 {
			return nil, fmt.Errorf("$View.WhenMCPSortedByUsing requires four string literals")
		}
		var args [4]string
		for i, arg := range call.Args {
			literal, ok := arg.(*expr.Literal)
			if !ok || literal.Type() != reflect.TypeFor[string]() {
				return nil, fmt.Errorf("$View.WhenMCPSortedByUsing requires four string literals")
			}
			args[i] = literal.Value
		}
		for _, field := range args[:3] {
			parts, err := sqlparser.TableIdentifierParts(field)
			if err != nil || len(parts) != 1 || parts[0] != field {
				return nil, fmt.Errorf("$View.WhenMCPSortedByUsing requires unqualified output names")
			}
		}
		if args[0] == args[1] || args[0] == args[2] || args[1] == args[2] {
			return nil, fmt.Errorf("$View.WhenMCPSortedByUsing requires distinct output names")
		}
		if args[3] != "ASC" && args[3] != "DESC" {
			return nil, fmt.Errorf("$View.WhenMCPSortedByUsing requires ASC or DESC tie-breaker direction")
		}
		if result == nil {
			result = make(map[AuthoredOrder]struct{})
		}
		result[AuthoredOrder{Column: args[0], Replacement: args[1], TieBreaker: args[2], TieDirection: args[3]}] = struct{}{}
	}
	return result, nil
}
