package server

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"time"
)

// statsInterval is how often runtime gauges (memory, goroutines, fds) are
// refreshed: RabbitMQ's collect_statistics_interval default of 5000 ms.
const statsInterval = 5 * time.Second

// startSystemMetricsCollection refreshes runtime gauges every statsInterval
// and walks the data dir every systemMetricsInterval.
func (s *Server) startSystemMetricsCollection(ctx context.Context) {
	if s.MetricsCollector == nil {
		return
	}

	stats := time.NewTicker(statsInterval)
	defer stats.Stop()
	disk := time.NewTicker(s.systemMetricsInterval())
	defer disk.Stop()

	s.collectRuntimeMetrics()
	s.updateDiskMetrics()

	for {
		select {
		case <-stats.C:
			s.collectRuntimeMetrics()
		case <-disk.C:
			s.updateDiskMetrics()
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

// collectRuntimeMetrics refreshes uptime, memory, GC, goroutine and fd gauges.
func (s *Server) collectRuntimeMetrics() {
	s.MetricsCollector.UpdateServerUptime(time.Since(s.StartTime).Seconds())

	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	s.MetricsCollector.UpdateMemoryMetrics(float64(m.Sys), float64(m.HeapInuse))
	if m.NumGC > 0 {
		lastPause := m.PauseNs[(m.NumGC+255)%256]
		s.MetricsCollector.RecordGCPause(float64(lastPause) / 1e9)
	}
	s.MetricsCollector.UpdateGoroutines(float64(runtime.NumGoroutine()))
	s.updateFileDescriptors()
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
