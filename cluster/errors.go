package cluster

import (
	"fmt"

	"github.com/kishorep26/brickdb/dberr"
	"github.com/kishorep26/brickdb/raft"
)

// Error is a replication error with a PostgreSQL SQLSTATE code, so the wire
// server reports it like any other typed error.
type Error struct {
	Code string
	Msg  string
	Err  error
}

func (e *Error) Error() string { return e.Msg }

// Unwrap returns the cause.
func (e *Error) Unwrap() error { return e.Err }

// SQLState returns the code.
func (e *Error) SQLState() string { return e.Code }

// Is makes errors.Is match two Errors with the same code and message, so the
// sentinel values below work after they have been wrapped.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Code == e.Code && t.Msg == e.Msg
}

// NotLeaderError is returned when a request needs the leader and this node is
// not it. Nothing was executed.
type NotLeaderError struct {
	Leader raft.NodeID // raft.None if no leader is known
	Addr   string      // the leader's client address, if configured
}

func (e *NotLeaderError) Error() string {
	switch {
	case e.Leader == raft.None:
		return "this node is not the leader, and no leader is known right now; retry shortly"
	case e.Addr != "":
		return fmt.Sprintf("this node is not the leader; connect to node %d at %s", e.Leader, e.Addr)
	}
	return fmt.Sprintf("this node is not the leader; connect to node %d", e.Leader)
}

// SQLState returns read_only_sql_transaction, which PostgreSQL standbys use.
func (e *NotLeaderError) SQLState() string { return dberr.ReadOnlyTransaction }

var (
	// ErrClosed is returned once the node has been closed.
	ErrClosed error = &Error{Code: dberr.AdminShutdown, Msg: "this node is shutting down"}
	// ErrUnknownOutcome is returned by COMMIT when the leader stopped waiting
	// before it learned whether the transaction was committed. The
	// transaction may or may not take effect.
	ErrUnknownOutcome error = &Error{Code: dberr.ResolutionUnknown,
		Msg: "the outcome of this transaction is unknown: it was sent to the cluster but not confirmed in time, and may still commit"}
	// ErrAborted is returned when the cluster aborted a transaction before it
	// committed. Nothing was applied; the transaction can be retried.
	ErrAborted error = &Error{Code: dberr.SerializationFailure,
		Msg: "transaction aborted: this node stopped being the leader before the transaction was committed; nothing was applied"}

	errLostLeadership            = ErrAborted
	errReplicationConflict error = &Error{Code: dberr.SerializationFailure,
		Msg: "transaction aborted: it was blocking replication on this node; retry it"}
	errUnavailable error = &Error{Code: dberr.CannotConnectNow,
		Msg: "the cluster did not respond in time: there may be no leader, or no majority of nodes reachable"}
	errWriterBusy error = &Error{Code: dberr.LockNotAvailable,
		Msg: "timed out waiting for another transaction that is writing"}
	errReserved error = &Error{Code: dberr.FeatureNotSupported,
		Msg: "table " + MetaTable + " belongs to the replication layer and cannot be changed"}
)

func inFailedTxn(cause error) error {
	return &Error{Code: dberr.InFailedTransaction,
		Msg: "current transaction is aborted, commands ignored until end of transaction block (" + cause.Error() + ")", Err: cause}
}
