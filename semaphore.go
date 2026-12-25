package main

// semaphoreUnit is 1 MiB, so a byteSemaphore counts bytes in whole MiB.
const semaphoreUnit = 1 << 20

// unitsFor returns the number of units that hold bytes.
func unitsFor(bytes int) int { return (bytes + semaphoreUnit - 1) / semaphoreUnit }

// A byteSemaphore bounds the bytes that its holders keep at once. Only the caller that holds queue fills held, so
// large acquires complete in turn.
type byteSemaphore struct{ queue, held chan struct{} }

func newByteSemaphore(bytes int) byteSemaphore {
	return byteSemaphore{queue: make(chan struct{}, 1), held: make(chan struct{}, bytes/semaphoreUnit)}
}

// acquire waits for the units that hold bytes, at most the whole semaphore, and returns their number.
func (shared byteSemaphore) acquire(bytes int) int {
	count := min(unitsFor(bytes), cap(shared.held))
	shared.queue <- struct{}{}
	defer func() { <-shared.queue }()
	for range count {
		shared.held <- struct{}{}
	}
	return count
}

func (shared byteSemaphore) release(count int) {
	for range count {
		<-shared.held
	}
}
