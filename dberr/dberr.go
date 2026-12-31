// Package dberr defines typed SQL errors carrying PostgreSQL SQLSTATE codes,
// so callers (the wire server, tests) classify errors with errors.As
// instead of matching message text.
package dberr

import (
	"errors"
	"fmt"
)

// SQLSTATE codes used by BrickDB.
const (
	UniqueViolation         = "23505"
	NotNullViolation        = "23502"
	UndefinedTable          = "42P01"
	UndefinedColumn         = "42703"
	UndefinedFunction       = "42883"
	AmbiguousColumn         = "42702"
	DuplicateObject         = "42P07"
	DuplicateColumn         = "42701"
	GroupingError           = "42803"
	DatatypeMismatch        = "42804"
	SyntaxError             = "42601"
	DivisionByZero          = "22012"
	NumericOutOfRange       = "22003"
	InvalidParameter        = "22023"
	ProgramLimitExceeded    = "54000"
	FeatureNotSupported     = "0A000"
	ActiveTransaction       = "25001"
	NoActiveTransaction     = "25P01"
	InvalidTransactionState = "25000"
	InternalError           = "XX000"

	// Used by the replication layer.
	ReadOnlyTransaction  = "25006" // this node is not the leader
	InFailedTransaction  = "25P02" // the transaction was aborted; end it first
	SerializationFailure = "40001" // aborted by the cluster; safe to retry
	ResolutionUnknown    = "08007" // the commit may or may not have happened
	CannotConnectNow     = "57P03" // no leader, or no quorum, right now
	AdminShutdown        = "57P01"
	DataCorrupted        = "XX001"
	LockNotAvailable     = "55P03"
	IOError              = "58030"
)

// Error is an error with a SQLSTATE code.
type Error struct {
	Code string
	Msg  string
	Err  error // optional cause
}

func (e *Error) Error() string { return e.Msg }

// Unwrap returns the cause.
func (e *Error) Unwrap() error { return e.Err }

// SQLState returns the code.
func (e *Error) SQLState() string { return e.Code }

// New returns an Error with a formatted message. A %w verb is honoured.
func New(code, format string, args ...any) *Error {
	err := fmt.Errorf(format, args...)
	return &Error{Code: code, Msg: err.Error(), Err: errors.Unwrap(err)}
}

// Stater is implemented by errors that know their SQLSTATE.
type Stater interface{ SQLState() string }

// Code returns the SQLSTATE of err, or "" if it has none.
func Code(err error) string {
	var s Stater
	if errors.As(err, &s) {
		return s.SQLState()
	}
	return ""
}

// Is reports whether err carries the given SQLSTATE.
func Is(err error, code string) bool { return Code(err) == code }
