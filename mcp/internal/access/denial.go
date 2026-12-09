// Package access classifies failures returned by native MCP access callbacks.
package access

import (
	"errors"

	"github.com/viant/authz"
	"github.com/viant/mcp/client/catalog"
)

// Denied requires every cause to be a denial. A denial joined to a dependency
// failure cannot turn an incomplete authorization decision into an omission.
func Denied(err error) bool {
	return onlyDenials(err, nil)
}

// ResourceDenied identifies a resource revision denial, provided no other
// cause makes the authorization decision incomplete.
func ResourceDenied(err error) bool {
	return errors.Is(err, catalog.ErrResourceDenied) && onlyDenials(err, catalog.ErrResourceDenied)
}

func onlyDenials(err, additionalDenial error) bool {
	if err == nil {
		return false
	}
	switch wrapped := err.(type) {
	case interface{ Unwrap() []error }:
		causes := wrapped.Unwrap()
		if len(causes) == 0 {
			return false
		}
		for _, cause := range causes {
			if !onlyDenials(cause, additionalDenial) {
				return false
			}
		}
		return true
	case interface{ Unwrap() error }:
		return onlyDenials(wrapped.Unwrap(), additionalDenial)
	default:
		return errors.Is(err, authz.ErrDenied) || errors.Is(err, additionalDenial)
	}
}
