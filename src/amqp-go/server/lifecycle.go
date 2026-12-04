package server

import (
	"strings"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
)

// isListenerClosedErr returns true if the error indicates the listener
// was already closed, which Shutdown expects when Stop has already run.
func isListenerClosedErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "use of closed network connection") ||
		strings.Contains(msg, "already closed")
}

// LifecycleState is where the server is in its life: stopped (built, or shut
// down), running (Serve has bound its listener) or stopping (Shutdown began).
type LifecycleState int

const (
	StateStopped LifecycleState = iota
	StateRunning
	StateStopping
)

// LifecycleManager records the server's lifecycle state and uptime for
// Health. Serve marks it running and Shutdown moves it through stopping to
// stopped; it starts and stops nothing itself.
type LifecycleManager struct {
	state      LifecycleState
	stateMutex sync.RWMutex
	startTime  time.Time
	stopTime   time.Time
}

// GetState returns the current lifecycle state
func (lm *LifecycleManager) GetState() LifecycleState {
	lm.stateMutex.RLock()
	defer lm.stateMutex.RUnlock()
	return lm.state
}

// setState changes the current state (internal use)
func (lm *LifecycleManager) setState(state LifecycleState) {
	lm.stateMutex.Lock()
	defer lm.stateMutex.Unlock()
	lm.state = state
}

// markRunning records that the server is actually serving (listener bound).
// Serve calls it right after binding, so Health reports "healthy" while the
// server serves rather than only on its way down.
func (lm *LifecycleManager) markRunning() {
	lm.stateMutex.Lock()
	defer lm.stateMutex.Unlock()
	if lm.state == StateStopped {
		lm.state = StateRunning
		lm.startTime = time.Now()
		lm.stopTime = time.Time{}
	}
}

// GetUptime returns how long the server has been running
func (lm *LifecycleManager) GetUptime() time.Duration {
	lm.stateMutex.RLock()
	defer lm.stateMutex.RUnlock()

	if lm.state == StateRunning {
		return time.Since(lm.startTime)
	}
	if !lm.stopTime.IsZero() {
		return lm.stopTime.Sub(lm.startTime)
	}
	return 0
}

// Health returns the server health status
func (lm *LifecycleManager) Health() interfaces.HealthStatus {
	status := interfaces.HealthStatus{
		Uptime:    lm.GetUptime(),
		Timestamp: time.Now(),
	}

	switch lm.GetState() {
	case StateRunning:
		status.Status = "healthy"
	case StateStopping:
		status.Status = "stopping"
	case StateStopped:
		status.Status = "stopped"
	}

	return status
}
