package clusterraft

import "sync/atomic"

var fullFlushSync atomic.Bool

// SetFullFlushSync selects the macOS journal sync for this process: true is
// fcntl(F_FULLFSYNC), the documented storage.durability "flush" level; false is
// F_BARRIERFSYNC. Linux and other platforms use one sync for every level, so
// the setting has no effect there.
func SetFullFlushSync(on bool) { fullFlushSync.Store(on) }

// FullFlushSync reports the value last passed to SetFullFlushSync.
func FullFlushSync() bool { return fullFlushSync.Load() }

var journalSyncProbe atomic.Pointer[func()]

// SetJournalSyncProbe makes every journal data sync call probe first, so a test
// outside this package can see which level was set when the first sync ran. It
// returns a function that removes the probe.
func SetJournalSyncProbe(probe func()) (remove func()) {
	journalSyncProbe.Store(&probe)
	return func() { journalSyncProbe.Store(nil) }
}

func probeJournalSync() {
	if probe := journalSyncProbe.Load(); probe != nil {
		(*probe)()
	}
}
