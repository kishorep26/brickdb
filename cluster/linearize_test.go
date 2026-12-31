package cluster

import (
	"fmt"
	"sort"
)

// A small linearizability checker for a single integer register, after Wing
// and Gong's algorithm with the memoization of Lowe.
//
// A history is a set of operations, each with the wall-clock interval during
// which a client was waiting for it. The history is linearizable if the
// operations can be put in one order such that (1) the order respects real
// time: an operation that returned before another was called comes first,
// and (2) run in that order against one register, every operation gives the
// result its client actually saw.
//
// Operations whose outcome the client never learned (a timeout, an "outcome
// unknown" error) may have taken effect at any time after they were called,
// or never: they get an infinite return time and are optional.

type opKind uint8

const (
	opRead opKind = iota
	opWrite
	opAdd // add delta to the register
)

type op struct {
	kind     opKind
	value    int64 // read: the value seen; write: the value written; add: the delta
	call     int64 // nanoseconds
	ret      int64 // nanoseconds; maxTime if the outcome is unknown
	optional bool  // true if the operation may not have happened at all
}

const maxTime = int64(1<<63 - 1)

// apply runs o against the register state and reports whether the result the
// client saw is possible.
func (o op) apply(state int64) (int64, bool) {
	switch o.kind {
	case opRead:
		return state, state == o.value
	case opWrite:
		return o.value, true
	default:
		return state + o.value, true
	}
}

// linearizable reports whether history is linearizable from the given initial
// value. It handles up to 64 operations per call of search; callers split a
// long history into independent keys.
func linearizable(history []op, initial int64) bool {
	if len(history) > 64 {
		panic(fmt.Sprintf("linearizability check limited to 64 operations per key, got %d", len(history)))
	}
	ops := append([]op(nil), history...)
	sort.Slice(ops, func(i, j int) bool { return ops[i].call < ops[j].call })
	var required uint64
	for i, o := range ops {
		if !o.optional {
			required |= 1 << i
		}
	}
	type memo struct {
		done  uint64
		state int64
	}
	seen := map[memo]bool{}
	var search func(done uint64, state int64) bool
	search = func(done uint64, state int64) bool {
		if done&required == required {
			return true
		}
		if seen[memo{done, state}] {
			return false
		}
		seen[memo{done, state}] = true
		// An operation can be next only if no other pending operation
		// returned before it was called.
		minRet := maxTime
		for i, o := range ops {
			if done&(1<<i) == 0 && o.ret < minRet {
				minRet = o.ret
			}
		}
		for i, o := range ops {
			if done&(1<<i) != 0 || o.call > minRet {
				continue
			}
			if next, ok := o.apply(state); ok && search(done|1<<i, next) {
				return true
			}
		}
		return false
	}
	return search(0, initial)
}
