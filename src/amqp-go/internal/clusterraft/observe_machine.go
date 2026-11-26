package clusterraft

// ObserveMachine runs observe on the group's machine under the group lock, so it
// sees a state between two applied entries on any replica. observe must be
// cheap, and may not mutate or retain the machine.
func (g *Group) ObserveMachine(observe func(Machine)) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.stopped(); err != nil {
		return err
	}
	observe(g.cfg.Machine)
	return nil
}
