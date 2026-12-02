//go:build !linux

package server

// On non-Linux platforms (notably the darwin dev/test host) there is no clean,
// dependency-free way to read process RSS or a memory ceiling. The memory arm
// still resolves, against RabbitMQ's assumed 1 GiB total, but it trips only at
// a zero watermark, because RSS is unreadable; the Go runtime limit is set
// only for an absolute watermark. The disk arm (syscall.Statfs, see
// readDiskFreeBytes) works everywhere. Production runs on Linux, where
// readProcessRSSBytes reads /proc/self/statm. Tests inject deterministic
// samplers directly, so they are platform-independent.
func readProcessRSSBytes() (uint64, bool) { return 0, false }

func readTotalMemoryBytes() (uint64, bool) { return 0, false }
