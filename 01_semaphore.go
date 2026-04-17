// Semaphore controls the number of concurrent operations.
// A buffered chan struct{} is perfect: no data, just "slots".
//
// go run 01_semaphore.go
package main

import (
	"fmt"
	"sync"
	"time"
)

type Semaphore struct {
	slots chan struct{}
}

func NewSemaphore(n int) *Semaphore {
	return &Semaphore{slots: make(chan struct{}, n)}
}

// Acquire blocks until a slot is free.
func (s *Semaphore) Acquire() {
	s.slots <- struct{}{}
}

// Release frees a slot.
func (s *Semaphore) Release() {
	<-s.slots
}

// TryAcquire tries to acquire a slot within the given timeout.
func (s *Semaphore) TryAcquire(timeout time.Duration) bool {
	select {
	case s.slots <- struct{}{}:
		return true
	case <-time.After(timeout):
		return false
	}
}

// --- Example 1: limit concurrent DB queries ---

func queryDB(id int, sem *Semaphore, wg *sync.WaitGroup) {
	defer wg.Done()

	sem.Acquire()
	defer sem.Release()

	fmt.Printf("[DB] query %d started    (slots used: %d/3)\n", id, len(sem.slots))
	time.Sleep(200 * time.Millisecond) // simulate SQL query
	fmt.Printf("[DB] query %d done\n", id)
}

// --- Example 2: TryAcquire — drop task if no slot available in time ---

func processWithTimeout(id int, sem *Semaphore, wg *sync.WaitGroup) {
	defer wg.Done()

	if !sem.TryAcquire(100 * time.Millisecond) {
		fmt.Printf("[SKIP] task %d dropped — queue full\n", id)
		return
	}
	defer sem.Release()

	fmt.Printf("[RUN]  task %d running\n", id)
	time.Sleep(300 * time.Millisecond)
	fmt.Printf("[DONE] task %d finished\n", id)
}

func main() {
	fmt.Println("=== Semaphore: limit concurrent DB queries (max 3) ===")
	dbSem := NewSemaphore(3)
	var wg sync.WaitGroup

	for i := 1; i <= 8; i++ {
		wg.Add(1)
		go queryDB(i, dbSem, &wg)
	}
	wg.Wait()

	fmt.Println("\n=== TryAcquire: drop tasks when queue is full (max 2 concurrent) ===")
	timedSem := NewSemaphore(2)

	for i := 1; i <= 6; i++ {
		wg.Add(1)
		go processWithTimeout(i, timedSem, &wg)
	}
	wg.Wait()
}
