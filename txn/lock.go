package txn

import (
	"errors"
	"sync"
	"time"
)

// Mode is a lock mode.
type Mode int

// Lock modes, ordered by strength.
const (
	None Mode = iota
	Shared
	Exclusive
)

// Lock errors.
var (
	ErrLockTimeout = errors.New("txn: lock wait timeout")
	ErrDeadlock    = errors.New("txn: deadlock detected (concurrent lock upgrade)")
)

// LockManager implements strict two-phase locking at database granularity:
// any number of transactions may hold a shared lock, or exactly one may hold
// the exclusive lock. Locks are held until the transaction ends, which makes
// every schedule serializable. A shared holder may upgrade to exclusive; if
// two holders try to upgrade at once the second gets ErrDeadlock.
//
// Waiting writers block new readers so writers are not starved. The
// converse is not guaranteed: under a steady stream of writers a reader can
// keep losing the race and wait until its timeout.
//
// Deadlock detection is deliberately minimal. With a single lockable object
// the only possible cycle is two shared holders both upgrading, which a
// single "upgrader" slot detects; there is no wait-for graph, and every
// other wait is bounded by Timeout instead.
type LockManager struct {
	mu       sync.Mutex
	readers  map[uint64]bool
	writer   uint64
	upgrader uint64
	waitingW int
	changed  chan struct{}
	// Timeout bounds every lock wait.
	Timeout time.Duration
}

// NewLockManager returns a lock manager with a 5 second wait timeout.
func NewLockManager() *LockManager {
	return &LockManager{readers: map[uint64]bool{}, changed: make(chan struct{}), Timeout: 5 * time.Second}
}

// Held returns the mode txid currently holds.
func (lm *LockManager) Held(txid uint64) Mode {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	return lm.heldLocked(txid)
}

func (lm *LockManager) heldLocked(txid uint64) Mode {
	switch {
	case lm.writer == txid && txid != 0:
		return Exclusive
	case lm.readers[txid]:
		return Shared
	}
	return None
}

func (lm *LockManager) broadcast() {
	close(lm.changed)
	lm.changed = make(chan struct{})
}

// Lock acquires mode for txid, waiting up to Timeout.
func (lm *LockManager) Lock(txid uint64, mode Mode) error {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	held := lm.heldLocked(txid)
	if held >= mode {
		return nil
	}
	deadline := time.Now().Add(lm.Timeout)
	var grantable func() bool
	cleanup := func() {}
	switch {
	case mode == Shared:
		grantable = func() bool { return lm.writer == 0 && lm.waitingW == 0 && lm.upgrader == 0 }
	case held == Shared:
		if lm.upgrader != 0 {
			return ErrDeadlock
		}
		lm.upgrader = txid
		cleanup = func() { lm.upgrader = 0; lm.broadcast() }
		grantable = func() bool { return lm.writer == 0 && len(lm.readers) == 1 }
	default:
		lm.waitingW++
		cleanup = func() { lm.waitingW--; lm.broadcast() }
		grantable = func() bool { return lm.writer == 0 && len(lm.readers) == 0 && lm.upgrader == 0 }
	}
	for !grantable() {
		wait := time.Until(deadline)
		if wait <= 0 {
			cleanup()
			return ErrLockTimeout
		}
		ch := lm.changed
		lm.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-ch:
		case <-timer.C:
		}
		timer.Stop()
		lm.mu.Lock()
	}
	if mode == Shared {
		lm.readers[txid] = true
		return nil
	}
	cleanup()
	delete(lm.readers, txid)
	lm.writer = txid
	return nil
}

// Release drops every lock held by txid.
func (lm *LockManager) Release(txid uint64) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	changed := false
	if lm.writer == txid && txid != 0 {
		lm.writer = 0
		changed = true
	}
	if lm.readers[txid] {
		delete(lm.readers, txid)
		changed = true
	}
	if changed {
		lm.broadcast()
	}
}
