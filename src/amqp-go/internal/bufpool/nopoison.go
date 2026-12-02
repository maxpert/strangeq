//go:build !race && !poolpoison

package bufpool

const Poisoned = false

func poison([]byte) {}

func onFreeList([][]byte, []byte) bool { return false }
