package dml

import "crypto/sha256"

// StatementError identifies a buffered Execute whose database call failed.
// The error retains the driver cause and a digest of the SQL template only.
type StatementError struct {
	template [sha256.Size]byte
	cause    error
}

func newStatementError(template string, cause error) *StatementError {
	return &StatementError{template: sha256.Sum256([]byte(template)), cause: cause}
}

func (e *StatementError) Error() string {
	if e == nil || e.cause == nil {
		return "statement execution failed"
	}
	return e.cause.Error()
}

func (e *StatementError) GoString() string { return e.Error() }

func (e *StatementError) Unwrap() error { return e.cause }

// MatchesStatement compares exact template bytes, independently of bound values.
func (e *StatementError) MatchesStatement(template string) bool {
	return e != nil && e.cause != nil && e.template == sha256.Sum256([]byte(template))
}
