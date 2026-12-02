package server

import "github.com/maxpert/amqp-go/internal/clusterqueue"

// Gateways lists the gateway processes holding a session, for the group
// leader's node-down sweep.
func (m *ClusterMachine) Gateways(dst []clusterqueue.Gateway) []clusterqueue.Gateway {
	return m.queues.Gateways(dst)
}

// QueueReady exposes an advisory read for the applied-state wait.
func (m *ClusterMachine) QueueReady(queue string, incarnation clusterqueue.QueueID) (bool, error) {
	return m.queues.QueueReady(queue, incarnation)
}

func (m *ClusterMachine) AssignmentReady(request clusterqueue.AssignmentRequest) (bool, error) {
	return m.queues.AssignmentReady(request)
}

func (m *ClusterMachine) CaptureAssignmentPage(request clusterqueue.AssignmentRequest) (func() ([]byte, error), int, error) {
	return m.queues.CaptureAssignmentPage(request)
}

func (m *ClusterMachine) CaptureAssignmentReplica(request clusterqueue.AssignmentRequest, coverage clusterqueue.AssignmentCoverage) (func() ([]byte, error), int, error) {
	return m.queues.CaptureAssignmentReplica(request, coverage)
}

func (m *ClusterMachine) CaptureLocalAssignmentPage(request clusterqueue.AssignmentRequest, allowBorrow bool) (func() (*clusterqueue.BorrowedAssignmentPage, error), int, error) {
	return m.queues.CaptureLocalAssignmentPage(request, allowBorrow)
}

func (m *ClusterMachine) CaptureBorrowedBodies(data []byte) (func() ([]byte, error), int, error) {
	return m.queues.CaptureBorrowedBodies(data)
}
