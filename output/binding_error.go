package output

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/viant/bindly"
	bindinput "github.com/viant/bindly/input"
	dexec "github.com/viant/datly/exec"
	dauth "github.com/viant/datly/runtime/auth"
	"github.com/viant/datly/spec"
	legacy "github.com/viant/xdatly/handler/response"
	modern "github.com/viant/xdatly/response"
)

// bindingBranch is bounded invocation-local provenance, never output discovery.
// Wrapper text is intentionally not part of owner or public-message authority.
type bindingBranch struct {
	owner                 *bindly.BindingError
	requiredAbsence       string
	input                 *bindinput.Error
	children              []*bindingBranch
	group                 bool
	nominal               *legacy.Error
	hasNominal            bool
	verifier, hasVerifier bool
}

func projectBindingErrors(cause error, status int, readerView string) (result []*legacy.Error, message, requiredMember string, ok bool) {
	// Foreign Unwrap implementations are not trusted to be well behaved.
	defer func() {
		if recover() != nil {
			result = nil
			message, requiredMember = "", ""
			ok = false
		}
	}()
	if entries, matched := maskedComponentServerError(cause, status, readerView); matched {
		return entries, http.StatusText(status), "", true
	}
	remaining := 128
	branch, valid := readBindingBranch(cause, &remaining)
	if !valid {
		return nil, "", "", false
	}
	if branch.hasVerifier {
		result, message, ok = branch.projectOpaqueVerifier(status, readerView)
		return result, message, "", ok
	}
	if branch.hasNominal {
		result, message, ok = branch.projectNominal(status, readerView)
		return result, message, "", ok
	}
	message = branch.integerPathMessage(status)
	approvedMessage := message
	if approvedMessage == "" {
		approvedMessage, _ = branch.failureMessage(status)
	}
	result, ok = branch.project(status, approvedMessage)
	if ok && !branch.group {
		requiredMember, _ = dexec.WrapperRequiredMember(branch.owner, status)
	}
	return result, message, requiredMember, ok
}

func readBindingBranch(err error, remaining *int) (*bindingBranch, bool) {
	if err == nil {
		return &bindingBranch{}, true
	}
	*remaining--
	if *remaining < 0 {
		return nil, false
	}
	n := &bindingBranch{}
	switch e := err.(type) {
	case modern.BodyError:
		return nil, false // genuine public bodies belong to the existing gateway.
	case *bindly.BindingError:
		if e == nil || strings.TrimSpace(e.Name) == "" {
			return nil, false
		}
		n.owner = e
		n.requiredAbsence, _ = e.RequiredAbsenceMessage()
	case *bindly.ResolutionGroupError:
		if e == nil {
			return nil, false
		}
		n.group = true
		for _, failure := range e.Failures() {
			child, ok := readBindingBranch(failure, remaining)
			if !ok || !child.hasOwner() {
				return nil, false
			}
			n.children = append(n.children, child)
			n.hasNominal = n.hasNominal || child.hasNominal
			n.hasVerifier = n.hasVerifier || child.hasVerifier
		}
		return n, len(n.children) > 0
	case *legacy.Error:
		// Only these public fields are authority. Err and Object are never traversed.
		if e == nil || e.Code < 400 || e.Code > 499 || strings.TrimSpace(e.Message) == "" || e.View != "" || e.Parameter != "" || e.Object != nil {
			return nil, false
		}
		n.nominal, n.hasNominal = e, true
		return n, true
	case *bindinput.Error:
		if e == nil {
			return nil, false
		}
		n.input = e
	case *dauth.VerificationFailure:
		// Retain only the exact opaque boundary; never inspect private authority.
		if e == nil {
			return nil, false
		}
		n.verifier, n.hasVerifier = true, true
		return n, true
	default:
		// Unknown status-coder authority can alter native classification. Do not
		// invoke it or replace its inherited code with a diagnostic default.
		if _, ok := err.(interface{ StatusCode() int }); ok {
			return nil, false
		}
		if _, ok := err.(interface{ As(any) bool }); ok {
			return nil, false
		}
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		n.group = true
		for _, cause := range joined.Unwrap() {
			if cause == nil {
				continue
			}
			child, ok := readBindingBranch(cause, remaining)
			if !ok || !child.hasOwner() {
				return nil, false
			}
			n.children = append(n.children, child)
			n.hasNominal = n.hasNominal || child.hasNominal
			n.hasVerifier = n.hasVerifier || child.hasVerifier
		}
		return n, len(n.children) > 0
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		cause := wrapped.Unwrap()
		if cause != nil {
			child, ok := readBindingBranch(cause, remaining)
			if !ok {
				return nil, false
			}
			n.children = []*bindingBranch{child}
			n.hasNominal = child.hasNominal
			n.hasVerifier = child.hasVerifier
		}
	}
	return n, true
}

// BindingFailureMessage projects only typed binding failures for transports
// without a declared error envelope. It never uses private diagnostic text.
func BindingFailureMessage(cause error, status int) (string, bool) {
	message, ok, _ := bindingFailureMessage(cause, status)
	return message, ok
}

// HTTPBindingFailureStatus shapes only the generic HTTP fallback. Declared
// response bodies and reader envelopes are selected by the gateway first.
func (p *Plan) HTTPBindingFailureStatus(route spec.RouteRef, message string, status int, cause error) any {
	safe, ok, jwtHeader := bindingFailureMessage(cause, status)
	if ok {
		message = safe
	}
	response := modern.Status{Status: "error", Message: message, Error: message}
	if p != nil && p.jwtBindingUnauthorizedEmptyDataPath != "" && route.Method == http.MethodGet &&
		route.Path == p.jwtBindingUnauthorizedEmptyDataPath && status == http.StatusUnauthorized && jwtHeader {
		return struct {
			modern.Status
			Data [0]struct{} `json:"data"`
		}{Status: response}
	}
	return response
}

func bindingFailureMessage(cause error, status int) (message string, ok, jwtHeader bool) {
	defer func() {
		if recover() != nil {
			message, ok, jwtHeader = "", false, false
		}
	}()
	if status < 400 || status >= 500 {
		return "", false, false
	}
	remaining := 128
	branch, valid := readBindingBranch(cause, &remaining)
	if !valid {
		return "", false, false
	}
	if branch.hasVerifier && !branch.hasNominal {
		owner, ancestors, message, ok := branch.opaqueVerifierOwner(status)
		return message, ok, ok && len(ancestors) == 0 && owner.Kind == "header" && strings.EqualFold(owner.In, "Authorization")
	}
	if message := branch.integerPathMessage(status); message != "" {
		return message, true, false
	}
	message, ok = branch.failureMessage(status)
	return message, ok, false
}

// Reuse the already bounded snapshot. Foreign Unwrap methods may be stateful;
// public admission must not traverse the original error graph a second time.
func (branch *bindingBranch) failureMessage(status int) (string, bool) {
	if branch == nil || status < 400 || status >= 500 || branch.hasNominal {
		return "", false
	}
	if branch.hasVerifier {
		_, _, message, ok := branch.opaqueVerifierOwner(status)
		return message, ok
	}
	// Only transparent wrappers may precede a binding chain. Once ownership
	// starts, each ancestor must directly own the next binding failure.
	for branch != nil && branch.owner == nil {
		if branch.group || branch.input != nil || len(branch.children) != 1 {
			return "", false
		}
		branch = branch.children[0]
	}
	for branch != nil && branch.owner != nil {
		owner := branch.owner
		if branch.group || branch.input != nil || owner.Message != "" || (owner.Code != 0 && owner.Code != status) {
			return "", false
		}
		if branch.requiredAbsence != "" {
			if branch.code(http.StatusBadRequest) != status {
				return "", false
			}
			return branch.requiredAbsence, true
		}
		if message, ok := dexec.WrapperValidationMessage(owner, status); ok {
			return message, true
		}
		if owner.Kind != "component" || len(branch.children) != 1 {
			return "", false
		}
		branch = branch.children[0]
	}
	return "", false
}

func (n *bindingBranch) integerPathMessage(status int) string {
	if status != http.StatusBadRequest || n.hasNominal || n.hasVerifier {
		return ""
	}
	// A nested component's path binding does not describe the caller's URL.
	for n.owner == nil && !n.group && n.input == nil && len(n.children) == 1 {
		n = n.children[0]
	}
	owner := n.owner
	if owner == nil || owner.Kind != "path" || owner.In == "" || n.group ||
		owner.Message != "" || (owner.Code != 0 && owner.Code != status) || len(n.children) != 1 {
		return ""
	}
	input := n.children[0].input
	if input == nil || (input.Code != 0 && input.Code != status) {
		return ""
	}
	cause, ok := input.Cause.(*strconv.NumError)
	if !ok || cause == nil || cause.Err != strconv.ErrSyntax ||
		(cause.Func != "ParseInt" && cause.Func != "ParseUint") {
		return ""
	}
	// Name is declared by the binding. Num and the parser's raw text are private.
	return owner.Name + " must be an integer"
}

// opaqueVerifierOwner shares the exact transport-owner admission used by
// declared reader envelopes and the plain custom-handler fallback.
func (n *bindingBranch) opaqueVerifierOwner(status int) (*bindly.BindingError, []*bindly.BindingError, string, bool) {
	if status < 400 || status >= 500 {
		return nil, nil, "", false
	}
	// Transparent wrappers may precede the entire chain, never bridge owners.
	for n != nil && n.owner == nil {
		if n.group || n.input != nil || n.hasNominal || n.verifier || len(n.children) != 1 {
			return nil, nil, "", false
		}
		n = n.children[0]
	}
	var ancestors []*bindly.BindingError
	for n != nil && n.owner != nil && n.owner.Kind == "component" {
		owner := n.owner
		if owner.Code != 0 || owner.Message != "" || n.group || n.input != nil || len(n.children) != 1 || n.children[0].owner == nil {
			return nil, nil, "", false
		}
		ancestors = append(ancestors, owner)
		n = n.children[0]
	}
	if n == nil || n.owner == nil || n.group || n.input != nil || n.hasNominal || len(n.children) != 1 || !n.children[0].verifier {
		return nil, nil, "", false
	}
	owner := n.owner
	if owner.Code < 400 || owner.Code >= 500 || owner.Code != status || strings.Contains(owner.Message, "${") {
		return nil, nil, "", false
	}
	switch owner.Kind {
	case "header", "query", "path", "cookie", "form", "body":
	default:
		return nil, nil, "", false
	}
	message := http.StatusText(owner.Code)
	if strings.TrimSpace(owner.Message) != "" {
		message = owner.Message
	}
	if strings.TrimSpace(message) == "" {
		return nil, nil, "", false
	}
	return owner, ancestors, message, true
}

// projectOpaqueVerifier retains reader owner/detail semantics while sharing
// only safe message admission with the custom-handler fallback.
func (n *bindingBranch) projectOpaqueVerifier(status int, readerView string) ([]*legacy.Error, string, bool) {
	if readerView == "" {
		return nil, "", false
	}
	owner, ancestors, message, ok := n.opaqueVerifierOwner(status)
	if !ok {
		return nil, "", false
	}
	cause := owner.Cause
	if cause == nil {
		cause = owner.Err
	}
	details := []*legacy.Error{{Parameter: owner.Name, Code: owner.Code, Message: message, Err: cause}}
	for i := len(ancestors) - 1; i >= 0; i-- {
		ancestor := ancestors[i]
		details = []*legacy.Error{{Parameter: ancestor.Name, Code: status, Message: message, Err: ancestor.Unwrap(), Object: details}}
	}
	details[0].View = readerView
	return details, message, true
}

// projectNominal admits only one already-read linear owner chain ending in the
// exact nominal public business record. No diagnostic method or private cause
// is called here; all other shapes retain the original plain envelope.
func (n *bindingBranch) projectNominal(status int, readerView string) ([]*legacy.Error, string, bool) {
	if readerView == "" {
		return nil, "", false
	}
	var owners []*bindly.BindingError
	for n != nil {
		if n.group || n.input != nil {
			return nil, "", false
		}
		if n.owner != nil {
			if n.owner.Message != "" || (n.owner.Code != 0 && n.owner.Code != status) {
				return nil, "", false
			}
			owners = append(owners, n.owner)
		}
		if n.nominal != nil {
			if len(owners) == 0 || n.nominal.Code != status {
				return nil, "", false
			}
			message := n.nominal.Message
			var details []*legacy.Error
			for i := len(owners) - 1; i >= 0; i-- {
				owner := owners[i]
				entry := &legacy.Error{Parameter: owner.Name, Code: status, Message: message, Err: owner.Unwrap()}
				if owner.Code == 0 && len(details) > 0 {
					entry.Object = details
				}
				details = []*legacy.Error{entry}
			}
			details[0].View = readerView
			return details, message, true
		}
		if len(n.children) != 1 {
			return nil, "", false
		}
		n = n.children[0]
	}
	return nil, "", false
}

// A joined/group branch must carry complete owner authority even when an
// enclosing explicit code would prevent descent into its details.
func (n *bindingBranch) hasOwner() bool {
	if n.owner != nil {
		return true
	}
	if n.group {
		for _, child := range n.children {
			if !child.hasOwner() {
				return false
			}
		}
		return len(n.children) > 0
	}
	return len(n.children) == 1 && n.input == nil && n.children[0].hasOwner()
}

func (n *bindingBranch) code(fallback int) int {
	if n.owner != nil && n.owner.Code != 0 {
		return n.owner.Code
	}
	if n.input != nil && n.input.Code != 0 {
		return n.input.Code
	}
	for _, child := range n.children {
		if code := child.code(0); code != 0 {
			return code
		}
	}
	if n.input != nil {
		return http.StatusBadRequest
	}
	return fallback
}

func (n *bindingBranch) project(status int, approvedMessage string) ([]*legacy.Error, bool) {
	if n.owner != nil {
		code := n.code(status)
		if code < http.StatusBadRequest || code > 599 {
			return nil, false
		}
		message, ok := n.publicText(code, approvedMessage)
		if !ok {
			return nil, false
		}
		entry := &legacy.Error{Parameter: n.owner.Name, Code: code, Err: n.owner.Unwrap(), Message: message}
		if n.owner.Code == 0 && len(n.children) > 0 {
			details, ok := n.children[0].owners(code, approvedMessage)
			if !ok {
				return nil, false
			}
			if len(details) > 0 {
				entry.Object = details
			}
		}
		return []*legacy.Error{entry}, true
	}
	return n.owners(status, approvedMessage)
}

// owners permits diagnostic leaves only below a real owner. At the public root
// every joined branch needs its own owner; mixed/partial trees are discarded.
func (n *bindingBranch) owners(status int, approvedMessage string) ([]*legacy.Error, bool) {
	if n.owner != nil {
		return n.project(status, approvedMessage)
	}
	if n.group {
		var entries []*legacy.Error
		for _, child := range n.children {
			next, ok := child.project(status, approvedMessage)
			if !ok || len(next) == 0 {
				return nil, false
			}
			entries = append(entries, next...)
		}
		return entries, len(entries) > 0
	}
	if len(n.children) == 1 && n.input == nil {
		return n.children[0].owners(status, approvedMessage)
	}
	if n.input != nil || len(n.children) == 0 {
		return nil, true
	}
	return nil, false
}

func (n *bindingBranch) publicText(status int, approvedMessage string) (string, bool) {
	if status >= http.StatusInternalServerError {
		return http.StatusText(status), true
	}
	// Admission belongs to the complete original chain, not an individual child.
	// Re-rooting a rejected chain could disclose a body diagnostic through an
	// unrelated owner, private bridge, join or conflicting selected status.
	if n.owner != nil && n.owner.Message == "" && status == http.StatusBadRequest && approvedMessage != "" {
		return approvedMessage, true
	}
	safe, ok := n.safeNativeError()
	if !ok {
		return "", false
	}
	return dexec.ErrorMessage(safe, status), true
}

// safeNativeError reuses native public formatting on fresh provenance copies.
// It never exposes an opaque diagnostic or wrapper prefix through a new entry.
func (n *bindingBranch) safeNativeError() (error, bool) {
	if n.owner != nil {
		clone := *n.owner
		if clone.Message == "" {
			if text, ok := n.requiredText(); ok {
				clone.Message = text
			}
		}
		clone.Err = nil
		clone.Cause = nil
		if len(n.children) > 0 {
			cause, ok := n.children[0].safeNativeError()
			if !ok {
				return nil, false
			}
			clone.Cause = cause
		}
		// A template that needs private interpolation has no safe projection here.
		// This recognizes existing binding template syntax, never English wording.
		if strings.Contains(clone.Message, "${error}") {
			return nil, false
		}
		if clone.Message == "" && clone.Cause == nil {
			return nil, false
		}
		return &clone, true
	}
	if n.input != nil {
		return &bindinput.Error{Code: n.code(http.StatusBadRequest)}, true
	}

	if n.group {
		var causes []error
		for _, child := range n.children {
			cause, ok := child.safeNativeError()
			if !ok {
				return nil, false
			}
			causes = append(causes, cause)
		}
		return errors.Join(causes...), len(causes) > 0
	}
	if len(n.children) == 1 {
		return n.children[0].safeNativeError()
	}
	return nil, false
}

// requiredText carries only the exact absence owner's safe literal through a
// linear binding chain. Authored messages and groups retain their existing policy.
func (n *bindingBranch) requiredText() (string, bool) {
	if n == nil || n.group || n.input != nil || n.owner == nil || n.owner.Message != "" {
		return "", false
	}
	if n.requiredAbsence != "" {
		return n.requiredAbsence, true
	}
	if len(n.children) == 1 {
		return n.children[0].requiredText()
	}
	return "", false
}

// readerBindingSource retains source identity without changing error status,
// public bodies, or transport encoding. Only a compiled native reader issues it.
type readerBindingSource struct {
	cause error
	view  string
}

func (e *readerBindingSource) Error() string { return e.cause.Error() }
func (e *readerBindingSource) Unwrap() error { return e.cause }

// sourceReaderView accepts only transparent, single-cause forwarding. A new
// binding owner or joined outcome must not borrow a descendant's source name.
func sourceReaderView(cause error) (view string) {
	defer func() {
		if recover() != nil {
			view = ""
		}
	}()
	for remaining := 128; cause != nil && remaining > 0; remaining-- {
		if source, ok := cause.(*readerBindingSource); ok {
			return source.view
		}
		switch cause.(type) {
		case *bindly.BindingError, *bindinput.Error, *bindly.ResolutionGroupError,
			interface{ Unwrap() []error }, interface{ StatusCode() int }, interface{ As(any) bool }:
			return ""
		}
		next, ok := cause.(interface{ Unwrap() error })
		if !ok {
			return ""
		}
		cause = next.Unwrap()
	}
	return ""
}

// PreserveReaderBindingSource is used by scoped invocation after completion.
// It records only validated binding failures; nominal business errors remain exact.
func (p *Plan) PreserveReaderBindingSource(cause error) (result error) {
	result = cause
	defer func() {
		if recover() != nil {
			result = cause
		}
	}()
	if cause == nil || p == nil || p.errorEnvelope == nil || p.errorEnvelope.readerView == "" {
		return cause
	}
	if _, ok := cause.(*legacy.Error); ok {
		return cause
	}
	// Validate the entire graph before status traversal: errors.As alone is
	// unbounded and permits application-defined As/Unwrap implementations.
	remaining := 128
	branch, valid := readBindingBranch(cause, &remaining)
	if !valid || branch.hasNominal || branch.hasVerifier {
		return cause
	}
	status := branch.code(0)
	if status < 400 || status > 499 {
		return cause
	}
	approvedMessage, _ := branch.failureMessage(status)
	if _, ok := branch.project(status, approvedMessage); !ok {
		return cause
	}
	return &readerBindingSource{cause: cause, view: p.errorEnvelope.readerView}
}
