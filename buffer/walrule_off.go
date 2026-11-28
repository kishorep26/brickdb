//go:build brickdb_nowalrule

package buffer

// enforceWALRule is false only under the brickdb_nowalrule test tag: dirty
// pages are written without first flushing the log. Never ship this.
const enforceWALRule = false
