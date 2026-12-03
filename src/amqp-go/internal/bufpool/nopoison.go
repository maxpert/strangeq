//go:build !race && !poolpoison

package bufpool

const Poisoned = false

func poison([]byte) {}

func onFreeList([]retired, []byte) bool { return false }
