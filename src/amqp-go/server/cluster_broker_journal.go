package server

// JournalAlarmBand reports the journal bytes in use and the used-bytes values
// at which the journal alarm raises and clears. ok is false when the submitter
// does not expose a journal.
func (b *ClusterBroker) JournalAlarmBand() (used, set, clear int64, ok bool) {
	source, has := b.cluster.(interface {
		JournalAlarmBand() (used, set, clear int64, ok bool)
	})
	if !has {
		return 0, 0, 0, false
	}
	return source.JournalAlarmBand()
}
