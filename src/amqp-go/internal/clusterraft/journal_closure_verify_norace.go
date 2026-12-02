//go:build !race

package clusterraft

// journalClosureVerify is off outside race builds; see the race twin.
const journalClosureVerify = false
