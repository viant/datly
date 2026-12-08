package dql

import (
	"fmt"
	"go/token"
	"strconv"
	"strings"

	"github.com/viant/datly/spec"
)

func parseComponentSettings(blocks []directiveBlock) (ret *componentSettings, err error) {
	var active directiveBlock
	defer func() { err = wrapDirectiveError(err, active) }()
	ret = &componentSettings{}
	constantNames := map[string]string{}
	var primitivePairs []spec.MCPPrimitivePair
	var internalDeclared bool
	var cacheDeclared bool
	for _, block := range blocks {
		if block.kind != directiveKindSetting && !isCubeSetting(block) {
			continue
		}
		active = block
		name, args, tail, ok := parseDirectiveCall(block.body)
		if !ok {
			return nil, fmt.Errorf("invalid setting: expected a directive call")
		}
		switch {
		case strings.EqualFold(name, "lazy_read_indexes"):
			if ret.LazyReadIndexes || len(args) != 0 || tail != "" {
				return nil, fmt.Errorf("lazy_read_indexes accepts no arguments or modifiers and may appear only once")
			}
			ret.LazyReadIndexes = true
		case strings.EqualFold(name, "protected_flush_tables"):
			if ret.ProtectedFlushTables != nil || len(args) == 0 || tail != "" {
				return nil, fmt.Errorf("protected_flush_tables requires nonempty quoted table identifiers, once, without modifiers")
			}
			ret.ProtectedFlushTables = make([]string, len(args))
			for i, arg := range args {
				value, quoted := parseQuotedLiteral(arg)
				if !quoted {
					return nil, fmt.Errorf("protected_flush_tables argument %d requires a quoted table identifier", i+1)
				}
				// Only ASCII case changes are part of table normalization. Preserve
				// non-ASCII bytes so canonical validation rejects lookalike names.
				canonical := []byte(value)
				for offset, ch := range canonical {
					if ch >= 'A' && ch <= 'Z' {
						canonical[offset] = ch + ('a' - 'A')
					}
				}
				ret.ProtectedFlushTables[i] = string(canonical)
			}
			if err := (&spec.Settings{ProtectedFlushTables: ret.ProtectedFlushTables}).ValidateProtectedFlushTables(); err != nil {
				return nil, err
			}
		case strings.EqualFold(name, "source_member"):
			if len(args) != 2 || tail != "" {
				return nil, fmt.Errorf("source_member requires quoted local owner and direct member names")
			}
			owner, ownerQuoted := parseQuotedLiteral(args[0])
			member, memberQuoted := parseQuotedLiteral(args[1])
			if !ownerQuoted || !memberQuoted || !token.IsIdentifier(owner) || !token.IsIdentifier(member) || owner == "_" || member == "_" || member == "Has" {
				return nil, fmt.Errorf("source_member requires a local owner and a direct non-marker member")
			}
			for _, prior := range ret.Generation.SourceMembers {
				if prior.Owner == owner && prior.Name == member {
					return nil, fmt.Errorf("duplicate source_member %s.%s", owner, member)
				}
			}
			ret.Generation.SourceMembers = append(ret.Generation.SourceMembers, spec.SourceMember{Owner: owner, Name: member})
		case strings.EqualFold(name, "source_input"):
			if len(args) != 1 || tail != "" || ret.Generation.SourceInput != "" {
				return nil, fmt.Errorf("source_input requires one quoted local input name, once")
			}
			value, quoted := parseQuotedLiteral(args[0])
			if !quoted || !token.IsIdentifier(value) {
				return nil, fmt.Errorf("source_input requires a local input identifier")
			}
			ret.Generation.SourceInput = value
		case strings.EqualFold(name, "borrow_sql_row"):
			if len(args) != 6 || tail != "" {
				return nil, fmt.Errorf("borrow_sql_row requires exactly six quoted literals without modifiers")
			}
			values := make([]string, 6)
			for i, arg := range args {
				value, quoted := parseQuotedLiteral(arg)
				if !quoted || strings.TrimSpace(value) != value || value == "" {
					return nil, fmt.Errorf("borrow_sql_row argument %d requires a nonempty quoted literal", i+1)
				}
				values[i] = value
			}
			row := spec.BorrowedSQLRow{BodyPath: values[0], Package: values[1], Type: values[2], OwnerURI: values[3], OwnerName: values[4], OwnerBodyPath: values[5], SourceStart: block.start, SourceEnd: block.end}
			if err := row.Validate(); err != nil {
				return nil, err
			}
			for _, prior := range ret.Generation.BorrowedSQLRows {
				if prior.BodyPath == row.BodyPath {
					return nil, fmt.Errorf("borrow_sql_row body path %q is declared more than once", row.BodyPath)
				}
			}
			ret.Generation.BorrowedSQLRows = append(ret.Generation.BorrowedSQLRows, row)
		case strings.EqualFold(name, "handler_adapter"):
			if ret.HandlerAdapter != "" || len(args) != 1 || tail != "" {
				return nil, fmt.Errorf("handler_adapter requires one quoted factory, once, without modifiers")
			}
			factory, quoted := parseQuotedLiteral(args[0])
			if !quoted || strings.TrimSpace(factory) == "" {
				return nil, fmt.Errorf("handler_adapter requires a nonempty quoted factory")
			}
			ret.HandlerAdapter = strings.TrimSpace(factory)
		case strings.EqualFold(name, "handler_factory"):
			if ret.HandlerFactory != "" || len(args) < 1 || len(args) > 2 || tail != "" {
				return nil, fmt.Errorf("handler_factory requires a quoted factory and optional component name, once, without modifiers")
			}
			factory, ok := parseQuotedLiteral(args[0])
			if !ok || strings.TrimSpace(factory) == "" {
				return nil, fmt.Errorf("handler_factory requires a nonempty quoted factory")
			}
			ret.HandlerFactory = strings.TrimSpace(factory)
			if len(args) == 2 {
				name, ok := parseQuotedLiteral(args[1])
				if !ok || !token.IsIdentifier(name) {
					return nil, fmt.Errorf("handler_factory component name must be a quoted identifier")
				}
				ret.HandlerName = name
			}
		case strings.EqualFold(name, "route"), strings.EqualFold(name, "api_key"), strings.EqualFold(name, "request_body_mode"):
			// Route settings are validated by parseRouteDirective.
		case strings.EqualFold(name, "internal"):
			if internalDeclared || len(args) != 1 || tail != "" {
				return nil, fmt.Errorf("internal requires one boolean value, once, without modifiers")
			}
			value := strings.TrimSpace(trimQuote(args[0]))
			if value != "true" && value != "false" {
				return nil, fmt.Errorf("internal requires true or false")
			}
			internalDeclared = true
			ret.Internal = value == "true"
		case strings.EqualFold(name, "mcp_folder"), strings.EqualFold(name, "mcp_skill_folder"):
			if len(args) != 3 || tail != "" {
				return nil, fmt.Errorf("mcp_folder requires namespace, root and URI prefix")
			}
			folder := spec.ResourceFolder{Namespace: trimQuote(args[0]), Root: trimQuote(args[1]), URIPrefix: trimQuote(args[2])}
			if strings.EqualFold(name, "mcp_skill_folder") {
				folder.Skills = []string{"."}
			}
			if err := folder.Validate(); err != nil {
				return nil, err
			}
			ret.MCPFolders = append(ret.MCPFolders, folder)
		case strings.EqualFold(name, "static_resource"), strings.EqualFold(name, "static_content"):
			if len(args) != 2 || tail != "" || ret.Static != nil {
				return nil, fmt.Errorf("%s requires exactly source and root, once", name)
			}
			source, sourceOK := parseQuotedLiteral(args[0])
			root, rootOK := parseQuotedLiteral(args[1])
			if !sourceOK || !rootOK {
				return nil, fmt.Errorf("%s arguments must be quoted literals", name)
			}
			ret.Static = &spec.StaticContent{Root: root}
			if strings.EqualFold(name, "static_resource") {
				ret.Static.Namespace = source
			} else {
				ret.Static.ContentURL = source
			}
		case strings.EqualFold(name, "useTemplate"):
			if len(args) == 0 {
				return nil, fmt.Errorf("invalid useTemplate directive: missing template type")
			}
			ret.Generation.Template = strings.TrimSpace(trimQuote(args[len(args)-1]))
			if ret.Generation.Template == "" {
				return nil, fmt.Errorf("invalid useTemplate directive: empty template type")
			}
		case strings.EqualFold(name, "sequence_strategy"):
			if len(args) != 1 || tail != "" || ret.SequenceStrategy != "" {
				return nil, fmt.Errorf("sequence_strategy requires exactly one quoted value, once, without modifiers")
			}
			value, quoted := parseQuotedLiteral(args[0])
			if !quoted || value == "" {
				return nil, fmt.Errorf("sequence_strategy requires a nonempty quoted value")
			}
			value = strings.ToLower(value)
			if err := (&spec.Settings{SequenceStrategy: value}).ValidateSequenceStrategy(); err != nil {
				return nil, err
			}
			ret.SequenceStrategy = value
		case strings.EqualFold(name, "connector"):
			if len(args) == 0 {
				return nil, fmt.Errorf("invalid connector directive: missing connector name")
			}
			ret.DefaultConnector = trimQuote(args[len(args)-1])
		case strings.EqualFold(name, "report"), strings.EqualFold(name, "cube"):
			report, err := parseReportSettings(name, args)
			if err != nil {
				return nil, err
			}
			if ret.Report != nil {
				report.Compose = ret.Report.Compose
			}
			ret.Report = report
		case strings.EqualFold(name, "cubeCompose"):
			if len(args) < 1 || len(args) > 12 || tail != "" {
				return nil, fmt.Errorf("cubeCompose requires enabled and optional MCP, max cubes, max limit, timeout, authored values type and projection relations")
			}
			enabled, parseErr := strconv.ParseBool(strings.TrimSpace(trimQuote(args[0])))
			if parseErr != nil {
				return nil, fmt.Errorf("cubeCompose enabled requires true or false")
			}
			if ret.Report == nil {
				ret.Report = &spec.ReportSettings{}
			}
			compose := &spec.CubeComposeSettings{Enabled: enabled}
			if len(args) > 1 {
				mcpTool, err := strconv.ParseBool(strings.TrimSpace(trimQuote(args[1])))
				if err != nil {
					return nil, fmt.Errorf("cubeCompose MCP tool requires true or false")
				}
				compose.MCPTool = &mcpTool
			}
			values := []*int{&compose.MaxCubes, &compose.MaxLimit, &compose.TimeoutMs}
			labels := []string{"max cubes", "max limit", "timeout milliseconds"}
			for index := 2; index < len(args) && index < 5; index++ {
				value, ok := parseIntArg(args[index])
				if !ok || value <= 0 {
					return nil, fmt.Errorf("cubeCompose %s requires a positive integer", labels[index-2])
				}
				*values[index-2] = value
			}
			if len(args) >= 6 {
				raw := strings.TrimSpace(args[5])
				if len(raw) < 2 || (raw[0] != '\'' && raw[0] != '"') || raw[len(raw)-1] != raw[0] {
					return nil, fmt.Errorf("cubeCompose values type requires a quoted Go type expression")
				}
				compose.ValuesType = trimQuote(raw)
				if strings.TrimSpace(compose.ValuesType) == "" && len(args) <= 7 {
					return nil, fmt.Errorf("cubeCompose values type cannot be empty")
				}
			}
			if len(args) >= 7 {
				value, err := strconv.ParseBool(strings.TrimSpace(trimQuote(args[6])))
				if err != nil {
					return nil, fmt.Errorf("cubeCompose projection relations requires true or false")
				}
				compose.ProjectionRelations = value
			}
			if len(args) > 7 {
				var err error
				compose.MCP, err = parseMCPExposure(args[7:])
				if err != nil {
					return nil, fmt.Errorf("invalid cubeCompose MCP exposure: %w", err)
				}
			}
			ret.Report.Compose = compose
		case strings.EqualFold(name, "cache"):
			cache, err := parseCacheSettings(args, tail)
			if err != nil {
				return nil, err
			}
			if ret.Cache != nil {
				cache.Warmup, cache.Warmups, cache.SharedCases = ret.Cache.Warmup, ret.Cache.Warmups, ret.Cache.SharedCases
			}
			ret.Cache = cache
			cacheDeclared = true
		case strings.EqualFold(name, "cache_warmup"):
			warmup, err := ParseCacheWarmupSettings(args)
			if err != nil {
				return nil, err
			}
			if ret.Cache == nil {
				ret.Cache = &spec.CacheSettings{}
			}
			if !cacheDeclared {
				ret.Cache.Enabled = true
			}
			// Repeated declarations are additive: one declaration keeps the
			// singular contract, a matching index identity merges cases, and a
			// different index appends a distinct plural warmup.
			if err := AppendCacheWarmupSettings(ret.Cache, warmup); err != nil {
				return nil, err
			}
		case strings.EqualFold(name, "cache_warmup_cases"):
			setName, warmupCase, err := parseCacheWarmupCases(args)
			if err != nil {
				return nil, err
			}
			if ret.Cache == nil {
				ret.Cache = &spec.CacheSettings{}
			}
			if ret.Cache.SharedCases == nil {
				ret.Cache.SharedCases = map[string][]*spec.CacheWarmupCase{}
			}
			ret.Cache.SharedCases[setName] = append(ret.Cache.SharedCases[setName], warmupCase)
		case strings.EqualFold(name, "DocGlobalURLs"), strings.EqualFold(name, "DocURL"), strings.EqualFold(name, "DocURLs"), strings.EqualFold(name, "DocBaseURL"):
			if len(args) == 0 || tail != "" {
				return nil, fmt.Errorf("%s requires resource references", name)
			}
			if !strings.EqualFold(name, "DocGlobalURLs") && !strings.EqualFold(name, "DocURLs") && len(args) != 1 {
				return nil, fmt.Errorf("%s requires exactly one value", name)
			}
			values := make([]string, len(args))
			for i, arg := range args {
				values[i] = strings.TrimSpace(trimQuote(arg))
				if values[i] == "" {
					return nil, fmt.Errorf("%s requires nonempty values", name)
				}
			}
			switch strings.ToLower(name) {
			case "docglobalurls":
				ret.Documentation.GlobalURLs = values
			case "docurl":
				ret.Documentation.DocURL = values[0]
			case "docurls":
				ret.Documentation.DocURLs = values
			case "docbaseurl":
				ret.Documentation.BaseURL = values[0]
			}
		case strings.EqualFold(name, "meta"):
			if len(args) == 0 {
				return nil, fmt.Errorf("invalid meta directive: missing path")
			}
			ret.Generation.DescriptionResource = strings.TrimSpace(trimQuote(args[len(args)-1]))
			if ret.Generation.DescriptionResource == "" {
				return nil, fmt.Errorf("invalid meta directive: empty path")
			}
		case strings.EqualFold(name, "route_name"):
			if len(args) != 3 || tail != "" {
				return nil, fmt.Errorf("route_name requires path, method and name")
			}
			ref, err := spec.ParseRouteRef(strings.TrimSpace(trimQuote(args[1])) + ":" + trimQuote(args[0]))
			if err != nil {
				return nil, err
			}
			value := strings.TrimSpace(trimQuote(args[2]))
			if value == "" {
				return nil, fmt.Errorf("route_name requires a nonempty name")
			}
			ret.routeNames = append(ret.routeNames, routeNameSetting{ref: ref, name: value, span: SourceSpan{Start: block.start, End: block.end}})
		case strings.EqualFold(name, "mcp_primitive_pair"):
			if len(args) != 3 || tail != "" {
				return nil, fmt.Errorf("mcp_primitive_pair requires a public path, add field and remove field")
			}
			path, p := parseQuotedLiteral(args[0])
			add, a := parseQuotedLiteral(args[1])
			remove, r := parseQuotedLiteral(args[2])
			if !p || !a || !r || path == "" || add == "" || remove == "" || add == remove {
				return nil, fmt.Errorf("invalid mcp_primitive_pair declaration")
			}
			primitivePairs = append(primitivePairs, spec.MCPPrimitivePair{Path: path, Add: add, Remove: remove})
		case strings.EqualFold(name, "mcp_route"):
			if len(args) < 2 || len(args) > 7 || tail != "" {
				return nil, fmt.Errorf("mcp_route requires METHOD:/path, name, optional description, description path, case format, strict arguments and hidden-input rejection")
			}
			ref, err := spec.ParseRouteRef(trimQuote(args[0]))
			if err != nil {
				return nil, err
			}
			exposure, err := parseMCPExposure(args[1:])
			if err != nil {
				return nil, err
			}
			ret.routeMCP = append(ret.routeMCP, routeMCPExposure{ref: ref, exposure: exposure, span: SourceSpan{Start: block.start, End: block.end}})
		case strings.EqualFold(name, "mcp"):
			mcp, err := parseMCPExposure(args)
			if err != nil {
				return nil, err
			}
			ret.MCP = mcp
			ret.mcpSpan = SourceSpan{Start: block.start, End: block.end}
		case strings.EqualFold(name, "mcpOnly"):
			if len(args) != 1 || tail != "" {
				return nil, fmt.Errorf("mcpOnly requires one boolean value")
			}
			enabled, parseErr := strconv.ParseBool(strings.TrimSpace(trimQuote(args[0])))
			if parseErr != nil {
				return nil, fmt.Errorf("mcpOnly requires true or false")
			}
			ret.MCPOnly = enabled
		case strings.EqualFold(name, "dest"):
			if len(args) == 0 {
				return nil, fmt.Errorf("invalid dest directive: missing destination")
			}
			ret.Generation.ViewFile = strings.TrimSpace(trimQuote(args[len(args)-1]))
			if ret.Generation.ViewFile == "" {
				return nil, fmt.Errorf("invalid dest directive: empty destination")
			}
		case strings.EqualFold(name, "input_dest"):
			if len(args) == 0 {
				return nil, fmt.Errorf("invalid input_dest directive: missing destination")
			}
			ret.Generation.InputFile = strings.TrimSpace(trimQuote(args[len(args)-1]))
			if ret.Generation.InputFile == "" {
				return nil, fmt.Errorf("invalid input_dest directive: empty destination")
			}
		case strings.EqualFold(name, "output_dest"):
			if len(args) == 0 {
				return nil, fmt.Errorf("invalid output_dest directive: missing destination")
			}
			ret.Generation.OutputFile = strings.TrimSpace(trimQuote(args[len(args)-1]))
			if ret.Generation.OutputFile == "" {
				return nil, fmt.Errorf("invalid output_dest directive: empty destination")
			}
		case strings.EqualFold(name, "router_dest"):
			if len(args) == 0 {
				return nil, fmt.Errorf("invalid router_dest directive: missing destination")
			}
			ret.Generation.RouterFile = strings.TrimSpace(trimQuote(args[len(args)-1]))
			if ret.Generation.RouterFile == "" {
				return nil, fmt.Errorf("invalid router_dest directive: empty destination")
			}
		case strings.EqualFold(name, "indexes_package"), strings.EqualFold(name, "file_prefix"), strings.EqualFold(name, "handler_dest"), strings.EqualFold(name, "lifecycle_dest"), strings.EqualFold(name, "mutation_dest"), strings.EqualFold(name, "resources_dest"), strings.EqualFold(name, "links_dest"), strings.EqualFold(name, "template_dest"), strings.EqualFold(name, "support_dest"), strings.EqualFold(name, "sql_dest"):
			expected := 1
			if strings.EqualFold(name, "support_dest") || strings.EqualFold(name, "sql_dest") {
				expected = 2
			}
			if len(args) != expected || tail != "" {
				return nil, fmt.Errorf("%s requires exactly %d quoted arguments", name, expected)
			}
			values := make([]string, len(args))
			for i, arg := range args {
				value, ok := parseQuotedLiteral(arg)
				if !ok || strings.TrimSpace(value) == "" {
					return nil, fmt.Errorf("%s requires nonempty quoted arguments", name)
				}
				values[i] = value
			}
			generation := &ret.Generation
			var destination *string
			switch strings.ToLower(name) {
			case "indexes_package":
				if !token.IsIdentifier(values[0]) || values[0] == "_" {
					return nil, fmt.Errorf("indexes_package requires an import alias")
				}
				destination = &generation.IndexesPackage
			case "file_prefix":
				destination = &generation.FilePrefix
			case "handler_dest":
				destination = &generation.HandlerFile
			case "lifecycle_dest":
				destination = &generation.LifecycleFile
			case "mutation_dest":
				destination = &generation.MutationFile
			case "resources_dest":
				destination = &generation.ResourcesFile
			case "links_dest":
				destination = &generation.LinksFile
			case "template_dest":
				destination = &generation.TemplateFile
			case "support_dest":
				if err := generation.SetSupportFile(values[0], values[1]); err != nil {
					return nil, err
				}
			case "sql_dest":
				if err := generation.SetSQLFile(values[0], values[1]); err != nil {
					return nil, err
				}
			}
			if destination != nil {
				if *destination != "" {
					return nil, fmt.Errorf("duplicate %s directive", name)
				}
				*destination = values[0]
			}
		case strings.EqualFold(name, "input_type"):
			if len(args) == 0 {
				return nil, fmt.Errorf("invalid input_type directive: missing type")
			}
			ret.InputType = trimQuote(args[len(args)-1])
		case strings.EqualFold(name, "output_type"):
			if len(args) == 0 {
				return nil, fmt.Errorf("invalid output_type directive: missing type")
			}
			ret.OutputType = trimQuote(args[len(args)-1])
		case strings.EqualFold(name, "marshal"):
			mime, typeName, err := parseMarshalLikeDirective("marshal", args)
			if err != nil {
				return nil, err
			}
			if strings.EqualFold(mime, "application/json") {
				ret.JSONMarshalType = typeName
			}
		case strings.EqualFold(name, "unmarshal"):
			mime, typeName, err := parseMarshalLikeDirective("unmarshal", args)
			if err != nil {
				return nil, err
			}
			switch strings.ToLower(strings.TrimSpace(mime)) {
			case "application/json":
				ret.JSONUnmarshalType = typeName
			case "application/xml":
				ret.XMLUnmarshalType = typeName
			}
		case strings.EqualFold(name, "format"):
			if len(args) == 0 {
				return nil, fmt.Errorf("invalid format directive: missing format")
			}
			ret.Format = normalizeFormat(trimQuote(args[len(args)-1]))
		case strings.EqualFold(name, "component_call_policy"):
			if tail != "" {
				return nil, fmt.Errorf("component_call_policy does not accept modifiers or trailing syntax")
			}
			if len(args) != 1 {
				return nil, fmt.Errorf("component_call_policy requires one policy")
			}
			value := trimQuote(args[0])
			if value == "" {
				return nil, fmt.Errorf("component_call_policy cannot be empty")
			}
			if ret.ComponentCallPolicy != "" && ret.ComponentCallPolicy != value {
				return nil, fmt.Errorf("conflicting component_call_policy declarations")
			}
			if err := (&spec.Settings{ComponentCallPolicy: value}).ValidateComponentCallPolicy(); err != nil {
				return nil, err
			}
			ret.ComponentCallPolicy = value
		case strings.EqualFold(name, "independent_child_transactions"):
			if len(args) != 1 {
				return nil, fmt.Errorf("independent_child_transactions requires one boolean")
			}
			value, err := strconv.ParseBool(trimQuote(args[0]))
			if err != nil {
				return nil, fmt.Errorf("independent_child_transactions requires true or false")
			}
			ret.IndependentChildTransactions = value
		case strings.EqualFold(name, "ignoreEmptyQueryParameters"):
			if len(args) != 1 {
				return nil, fmt.Errorf("ignoreEmptyQueryParameters requires one boolean")
			}
			value, err := strconv.ParseBool(trimQuote(args[0]))
			if err != nil {
				return nil, fmt.Errorf("ignoreEmptyQueryParameters requires true or false")
			}
			ret.IgnoreEmptyQueryParameters = &value
		case strings.EqualFold(name, "date_format"):
			if len(args) == 0 {
				return nil, fmt.Errorf("invalid date_format directive: missing format")
			}
			ret.DateFormat = trimQuote(args[len(args)-1])
		case strings.EqualFold(name, "case_format"):
			if len(args) == 0 {
				return nil, fmt.Errorf("invalid case_format directive: missing format")
			}
			ret.CaseFormat = trimQuote(args[len(args)-1])
		case strings.EqualFold(name, "response_compression"):
			if len(args) != 2 || tail != "" || ret.ResponseCompression != nil {
				return nil, fmt.Errorf("response_compression requires encoding and minimum byte size, once, without modifiers")
			}
			encoding, quoted := parseQuotedLiteral(args[0])
			minimum, valid := parseIntArg(args[1])
			if !quoted || !valid {
				return nil, fmt.Errorf("response_compression requires quoted encoding and an integer byte size")
			}
			ret.ResponseCompression = &spec.ResponseCompression{Encoding: encoding, MinSizeBytes: minimum}
			if err := ret.ResponseCompression.Validate(); err != nil {
				return nil, err
			}
		case strings.EqualFold(name, "nil_slice_policy"):
			if len(args) != 1 || tail != "" || (ret.Output != nil && ret.Output.NilSlicePolicy != "") {
				return nil, fmt.Errorf("nil_slice_policy requires one quoted policy, once, without modifiers")
			}
			policy, quoted := parseQuotedLiteral(args[0])
			if !quoted || (policy != "empty_array" && policy != "null") {
				return nil, fmt.Errorf("nil_slice_policy requires quoted 'empty_array' or 'null'")
			}
			if ret.Output == nil {
				ret.Output = &spec.OutputSettings{}
			}
			ret.Output.NilSlicePolicy = policy
		case strings.EqualFold(name, "physical_identity_miss_null_data"):
			if len(args) != 1 || tail != "" || (ret.Output != nil && ret.Output.PhysicalIdentityMissNullDataPath != "") {
				return nil, fmt.Errorf("physical_identity_miss_null_data requires one quoted GET path, once")
			}
			path, quoted := parseQuotedLiteral(args[0])
			if !quoted || !strings.HasPrefix(path, "/") {
				return nil, fmt.Errorf("physical_identity_miss_null_data requires a quoted GET path")
			}
			if ret.Output == nil {
				ret.Output = &spec.OutputSettings{}
			}
			ret.Output.PhysicalIdentityMissNullDataPath = path
		case strings.EqualFold(name, "jwt_binding_unauthorized_empty_data"):
			if len(args) != 1 || tail != "" || (ret.Output != nil && ret.Output.JWTBindingUnauthorizedEmptyDataPath != "") {
				return nil, fmt.Errorf("jwt_binding_unauthorized_empty_data requires one quoted GET path, once")
			}
			path, quoted := parseQuotedLiteral(args[0])
			if !quoted || !strings.HasPrefix(path, "/") {
				return nil, fmt.Errorf("jwt_binding_unauthorized_empty_data requires a quoted GET path")
			}
			if ret.Output == nil {
				ret.Output = &spec.OutputSettings{}
			}
			ret.Output.JWTBindingUnauthorizedEmptyDataPath = path
		case strings.EqualFold(name, "output_exclude"):
			if len(args) == 0 {
				return nil, fmt.Errorf("output_exclude requires at least one field path")
			}
			if ret.Output == nil {
				ret.Output = &spec.OutputSettings{}
			}
			for _, argument := range args {
				ret.Output.Exclude = append(ret.Output.Exclude, trimQuote(argument))
			}
		case strings.EqualFold(name, "client_input_type"):
			if len(args) != 1 || tail != "" || ret.Generation.ClientInputType != "" {
				return nil, fmt.Errorf("client_input_type requires one exported type name, once, without modifiers")
			}
			clientType, err := parseClientInputType(args[0])
			if err != nil {
				return nil, err
			}
			ret.Generation.ClientInputType = clientType
		case strings.EqualFold(name, "writer_omit_empty"):
			if len(args) != 1 || tail != "" {
				return nil, fmt.Errorf("writer_omit_empty requires one boolean without modifiers")
			}
			enabled, err := strconv.ParseBool(trimQuote(args[0]))
			if err != nil {
				return nil, err
			}
			ret.Generation.WriterOmitEmpty = enabled
		case strings.EqualFold(name, "output_omit_empty"):
			if len(args) != 1 {
				return nil, fmt.Errorf("output_omit_empty requires one boolean")
			}
			enabled, err := strconv.ParseBool(trimQuote(args[0]))
			if err != nil {
				return nil, err
			}
			if ret.Output == nil {
				ret.Output = &spec.OutputSettings{}
			}
			ret.Output.OmitEmpty = enabled
		case strings.EqualFold(name, "output_title"):
			if len(args) != 1 {
				return nil, fmt.Errorf("output_title requires one title")
			}
			if ret.Output == nil {
				ret.Output = &spec.OutputSettings{}
			}
			ret.Output.Title = trimQuote(args[0])
		case strings.EqualFold(name, "const"):
			if len(args) < 2 {
				return nil, fmt.Errorf("invalid const directive: expected name and value")
			}
			constantName := strings.TrimSpace(trimQuote(args[0]))
			if !token.IsIdentifier(constantName) {
				return nil, fmt.Errorf("invalid const directive: name %q must be a Go identifier", constantName)
			}
			canonicalName := strings.ToLower(constantName)
			if previous := constantNames[canonicalName]; previous != "" {
				return nil, fmt.Errorf("constant names %q and %q are ambiguous", previous, constantName)
			}
			constantNames[canonicalName] = constantName
			if ret.Const == nil {
				ret.Const = map[string]string{}
				ret.constSpans = map[string]SourceSpan{}
			}
			ret.Const[constantName] = trimQuote(args[1])
			ret.constSpans[canonicalName] = SourceSpan{Start: block.start, End: block.end}
		default:
			return nil, fmt.Errorf("unsupported setting %q", name)
		}
	}
	if err := ret.Generation.ValidateFilePrefix(); err != nil {
		return nil, err
	}
	if ret != nil && ret.MCPOnly && ret.MCP == nil && len(ret.routeMCP) == 0 {
		return nil, fmt.Errorf("mcpOnly requires an explicit mcp tool")
	}
	if len(primitivePairs) > 0 {
		if ret.MCP == nil {
			return nil, fmt.Errorf("mcp_primitive_pair requires a component mcp exposure")
		}
		ret.MCP.PrimitivePairs = primitivePairs
	}
	if ret.Internal && (ret.MCP != nil || len(ret.routeMCP) > 0 || ret.MCPOnly) {
		return nil, fmt.Errorf("internal(true) cannot expose MCP; use mcpOnly(true) for an MCP-only route")
	}
	if ret.Internal && ret.Static != nil {
		return nil, fmt.Errorf("internal(true) requires a component route, not static content")
	}
	if ret.Internal && ret.Report != nil {
		// Derived tools default to exposed; a private reader must not acquire
		// a public MCP entry indirectly through cube or compose generation.
		if ret.Report.MCPTool != nil && *ret.Report.MCPTool {
			return nil, fmt.Errorf("internal(true) cannot expose a report MCP tool")
		}
		ret.Report.MCPTool = new(bool)
		if compose := ret.Report.Compose; compose != nil {
			if compose.MCPTool != nil && *compose.MCPTool {
				return nil, fmt.Errorf("internal(true) cannot expose a compose MCP tool")
			}
			compose.MCPTool = new(bool)
		}
	}
	if err := (&spec.Settings{ComponentCallPolicy: ret.ComponentCallPolicy, IndependentChildTransactions: ret.IndependentChildTransactions}).ValidateComponentCallPolicy(); err != nil {
		return nil, err
	}
	if ret.HandlerFactory == "" && ret.HandlerAdapter == "" && !ret.LazyReadIndexes && ret.ProtectedFlushTables == nil && ret.ResponseCompression == nil && !ret.IndependentChildTransactions && ret.ComponentCallPolicy == "" && ret.Static == nil && len(ret.MCPFolders) == 0 && ret.Documentation.IsZero() && ret.Generation.IsZero() && ret.DefaultConnector == "" && ret.SequenceStrategy == "" && ret.Report == nil && ret.Cache == nil &&
		ret.InputType == "" && ret.OutputType == "" &&
		ret.MCP == nil && len(ret.routeMCP) == 0 && len(ret.routeNames) == 0 && ret.JSONMarshalType == "" &&
		ret.JSONUnmarshalType == "" && ret.XMLUnmarshalType == "" &&
		ret.Format == "" && ret.DateFormat == "" && ret.CaseFormat == "" && ret.Output == nil &&
		len(ret.Const) == 0 && ret.IgnoreEmptyQueryParameters == nil && !ret.MCPOnly && !ret.Internal {
		return nil, nil
	}
	if ret.Cache != nil {
		// Compile-time diagnostics: duplicate effective warmup identities or
		// unresolved shared case references fail here instead of at runtime.
		if _, err := ret.Cache.EffectiveWarmups(); err != nil {
			return nil, fmt.Errorf("invalid cache warmup configuration: %w", err)
		}
	}

	return ret, nil
}
