//go:build !race

package engine

// raceEnabled shortens the slowest randomized tests under the race detector.
const raceEnabled = false
