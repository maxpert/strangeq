package server

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"time"
)

// startSystemMetricsCollection starts a background goroutine to collect system metrics
func (s *Server) startSystemMetricsCollection(ctx context.Context) {
	if s.MetricsCollector == nil {
		return
	}

	ticker := time.NewTicker(s.systemMetricsInterval())
	defer ticker.Stop()

	// Collect once immediately
	s.collectSystemMetrics()

	for {
		select {
		case <-ticker.C:
			s.collectSystemMetrics()
		case <-ctx.Done():
			return
		}
	}
}

// systemMetricsInterval is how often the data dir is walked. The walk is
// O(files), so the legacy engine keeps 60 s. A cluster journal grows to GiBs
// in one run, where a 60 s gauge read 299 KB on a 2.9 GiB dir.
func (s *Server) systemMetricsInterval() time.Duration {
	if _, clustered := s.Broker.(*ClusterBroker); clustered {
		return 5 * time.Second
	}
	return 60 * time.Second
}

// collectSystemMetrics collects various system-level metrics
func (s *Server) collectSystemMetrics() {
	if s.MetricsCollector == nil {
		return
	}

	// Update uptime
	uptime := time.Since(s.StartTime).Seconds()
	s.MetricsCollector.UpdateServerUptime(uptime)

	// Collect memory stats
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	// Total memory used (heap + stack + other)
	s.MetricsCollector.UpdateMemoryMetrics(float64(m.Sys), float64(m.HeapInuse))

	// Record recent GC pauses
	if m.NumGC > 0 {
		// Get the most recent GC pause
		lastPause := m.PauseNs[(m.NumGC+255)%256]
		s.MetricsCollector.RecordGCPause(float64(lastPause) / 1e9) // Convert to seconds
	}

	// Update goroutine count
	s.MetricsCollector.UpdateGoroutines(float64(runtime.NumGoroutine()))

	// Update file descriptor count (Unix only)
	s.updateFileDescriptors()

	// Update disk metrics (if storage path is configured)
	s.updateDiskMetrics()
}

// updateFileDescriptors updates file descriptor metrics (Unix systems only)
func (s *Server) updateFileDescriptors() {
	// Count open file descriptors by reading /proc/self/fd
	// This is Linux-specific; on other systems this will be skipped
	fdDir := "/proc/self/fd"
	if entries, err := os.ReadDir(fdDir); err == nil {
		s.MetricsCollector.UpdateFileDescriptors(float64(len(entries)))
	}
}

// updateDiskMetrics updates disk usage metrics
func (s *Server) updateDiskMetrics() {
	if s.Config == nil {
		return
	}

	dataDir := s.Config.Storage.Path
	if dataDir == "" {
		dataDir = "./data"
	}

	// Get disk usage stats
	var stat syscall.Statfs_t
	if err := syscall.Statfs(dataDir, &stat); err != nil {
		// Silently fail - disk metrics are optional
		return
	}

	// Available space
	freeBytes := float64(stat.Bavail * uint64(stat.Bsize))
	s.MetricsCollector.UpdateDiskMetrics(freeBytes, 0) // We'll calculate used bytes separately

	// Calculate total disk used by server data
	usedBytes := s.calculateDataDirSize(dataDir)
	s.MetricsCollector.UpdateDiskMetrics(freeBytes, float64(usedBytes))
}

// calculateDataDirSize calculates the total size of files in the data directory
func (s *Server) calculateDataDirSize(dataDir string) int64 {
	var totalSize int64

	// Walk the data directory and sum up file sizes
	filepath.Walk(dataDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil // Skip files with errors
		}
		if !info.IsDir() {
			// ALLOCATED bytes, not apparent: the WAL is sparse, so info.Size()
			// over-reports it (see allocatedFileSize).
			totalSize += allocatedFileSize(info)
		}
		return nil
	})

	return totalSize
}
