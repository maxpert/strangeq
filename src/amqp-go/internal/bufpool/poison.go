//go:build race || poolpoison

package bufpool

// Poisoned reports that Put overwrites retired storage with 0xA5, so a read
// after the last-read point sees poison instead of the old bytes, and that a
// second Put of storage still on the free list panics. Race builds (every
// sqtest and CI run) and the poolpoison tag enable it.
const Poisoned = true

func poison(backing []byte) {
	for i := range backing {
		backing[i] = 0xA5
	}
}

// onFreeList reports that backing is already on its class's free list: a
// second Put would hand one buffer to two owners. The list holds at most
// capBytes/cap(backing) entries.
func onFreeList(free [][]byte, backing []byte) bool {
	for _, retired := range free {
		if &retired[0] == &backing[0] {
			return true
		}
	}
	return false
}
