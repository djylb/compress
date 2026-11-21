//go:build race

package conformance

// raceOn: sync.Pool drops Puts at random under the race detector.
const raceOn = true
