package cluster

import "testing"

// The checker is itself checked: it must accept histories that are
// linearizable and reject the classic anomalies.
func TestLinearizabilityChecker(t *testing.T) {
	w := func(v, call, ret int64) op { return op{kind: opWrite, value: v, call: call, ret: ret} }
	r := func(v, call, ret int64) op { return op{kind: opRead, value: v, call: call, ret: ret} }
	add := func(d, call, ret int64) op { return op{kind: opAdd, value: d, call: call, ret: ret} }
	unknown := func(o op) op { o.ret, o.optional = maxTime, true; return o }
	cases := []struct {
		name string
		h    []op
		want bool
	}{
		{"empty", nil, true},
		{"sequential", []op{w(1, 0, 1), r(1, 2, 3), w(2, 4, 5), r(2, 6, 7)}, true},
		{"read of the initial value", []op{r(0, 0, 1)}, true},
		{"concurrent write seen by an overlapping read", []op{w(1, 0, 10), r(1, 2, 3)}, true},
		{"concurrent write not yet seen", []op{w(1, 0, 10), r(0, 2, 3)}, true},
		// A read that starts after a write returned must see it.
		{"stale read", []op{w(1, 0, 1), r(0, 2, 3)}, false},
		// Once a value has been read, an earlier value cannot come back.
		{"time travel", []op{w(1, 0, 1), w(2, 2, 3), r(2, 4, 5), r(1, 6, 7)}, false},
		// Two reads during one write: the second cannot see the old value
		// after the first saw the new one.
		{"non-monotonic reads", []op{w(1, 0, 10), r(1, 1, 2), r(0, 3, 4)}, false},
		{"lost update", []op{add(1, 0, 1), add(1, 2, 3), r(1, 4, 5)}, false},
		{"both updates applied", []op{add(1, 0, 1), add(1, 2, 3), r(2, 4, 5)}, true},
		{"duplicated update", []op{add(1, 0, 1), r(2, 2, 3)}, false},
		// An operation with an unknown outcome may have happened ...
		{"unknown write that happened", []op{unknown(w(5, 0, 0)), r(5, 10, 11)}, true},
		// ... or not ...
		{"unknown write that did not happen", []op{unknown(w(5, 0, 0)), r(0, 10, 11)}, true},
		// ... but cannot happen before it was called ...
		{"unknown write seen too early", []op{r(5, 0, 1), unknown(w(5, 2, 0))}, false},
		// ... and cannot happen and then un-happen.
		{"unknown write flickers", []op{unknown(w(5, 0, 0)), r(5, 10, 11), r(0, 12, 13)}, false},
		{"unknown add applied twice", []op{unknown(add(1, 0, 0)), r(2, 10, 11)}, false},
	}
	for _, tc := range cases {
		if got := linearizable(tc.h, 0); got != tc.want {
			t.Errorf("%s: linearizable = %v, want %v", tc.name, got, tc.want)
		}
	}
}
