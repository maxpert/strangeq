package mqtt

func (s *Server) sessionSuperseded(sess *clientSession) bool {
	return s.cfg.PersistentStore.SessionSuperseded(sess.clientID, sess.epoch, sess.claimEpoch)
}

func (s *Server) fenceSuperseded(sess *clientSession) bool {
	if !s.sessionSuperseded(sess) {
		return false
	}
	go sess.disconnectTakenOver()
	return true
}

// FenceSupersededSession stops the old connection after another gateway
// commits a takeover. The Raft apply callback does no socket I/O itself.
func (s *Server) FenceSupersededSession(clientID string, sessionEpoch uint64) {
	if s.cfg.PersistentStore == nil {
		return
	}
	s.cancelPendingWills(clientID, sessionEpoch)
	s.clientsMu.RLock()
	session := s.clients[clientID]
	s.clientsMu.RUnlock()
	if session != nil {
		s.fenceSuperseded(session)
	}
}

func (c *clientSession) disconnectTakenOver() {
	if c.protocolLevel == ProtocolMQTT50 {
		_ = c.writePacket(&DisconnectPacket{ReasonCode: ReasonSessionTakenOver})
	}
	c.close()
}
