package exec

import (
	"context"
	"errors"
	"net/http"

	"github.com/viant/bindly"
	bindinput "github.com/viant/bindly/input"
	"github.com/viant/tagly/jsonx"
)

// ErrorMessage projects errors without an explicit response.BodyError payload.
// Authored binding messages remain intentional policy, including ${error};
// unclassified server failures never acquire a public diagnostic message.
func ErrorMessage(err error, status int) string {
	if err == nil {
		return http.StatusText(status)
	}
	var binding *bindly.BindingError
	if errors.As(err, &binding) && binding.Message != "" {
		return binding.Error()
	}
	if message, ok := WrapperValidationMessage(err, status); ok {
		return message
	}
	// The body filter owns this public diagnostic. It contains only the
	// submitted member's path and retains the original binding cause.
	var hidden *bindinput.HiddenInputError
	if status == http.StatusBadRequest && errors.As(err, &hidden) &&
		!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return hidden.Error()
	}
	if status < http.StatusInternalServerError {
		return err.Error()
	}
	return http.StatusText(status)
}

// WrapperValidationMessage admits only native wrapper validation owned directly
// by an external body binding. Wrappers, joins and dependency chains must first
// pass the bounded output provenance projector; arbitrary diagnostics and
// implementations of PublicMessage do not establish public authority.
func WrapperValidationMessage(err error, status int) (string, bool) {
	return wrapperValidation(err, status).PublicMessage()
}

// WrapperRequiredMember returns the declared missing member for an opted-in
// open whole body. The text and typed projections share the binding boundary.
func WrapperRequiredMember(owner *bindly.BindingError, status int) (string, bool) {
	if owner == nil || owner.In != "" {
		return "", false
	}
	return wrapperValidation(owner, status).RequiredMember()
}

func wrapperValidation(err error, status int) *jsonx.WrapperError {
	if status != http.StatusBadRequest {
		return nil
	}
	owner, ok := err.(*bindly.BindingError)
	if !ok || owner == nil || owner.Kind != "body" || owner.Name == "" || owner.Message != "" ||
		(owner.Code != 0 && owner.Code != http.StatusBadRequest) {
		return nil
	}
	input, ok := owner.Unwrap().(*bindinput.Error)
	if !ok || input == nil || (input.Code != 0 && input.Code != http.StatusBadRequest) {
		return nil
	}
	validation, _ := input.Cause.(*jsonx.WrapperError)
	return validation
}
