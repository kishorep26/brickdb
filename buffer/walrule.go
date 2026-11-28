//go:build !brickdb_nowalrule

package buffer

// enforceWALRule is true in every normal build. Building with the tag
// brickdb_nowalrule turns the WAL-before-data rule off; it exists only so
// the power-loss test can demonstrate that it catches the missing rule
// (see docs/recovery.md).
const enforceWALRule = true
