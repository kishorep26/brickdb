//go:build race

package raft

// raceEnabled is true when the tests are built with the race detector, which
// makes them roughly ten times slower. The simulation runs on one goroutine,
// so it has nothing for the detector to find and runs fewer seeds under it.
const raceEnabled = true
