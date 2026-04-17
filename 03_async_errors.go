// Async error handling: returning both result and error through channels.
// Pattern: wrap result + error in a struct so nothing is lost.
//
// go run 03_async_errors.go
package main

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Result carries either a value or an error — never both.
type Result struct {
	Value int
	Err   error
}

// fetchData simulates an unreliable external call.
func fetchData(id int) <-chan Result {
	out := make(chan Result, 1) // buffered: goroutine never blocks
	go func() {
		time.Sleep(time.Duration(rand.Intn(200)) * time.Millisecond)
		if rand.Intn(3) == 0 {
			out <- Result{Err: fmt.Errorf("service %d unavailable", id)}
		} else {
			out <- Result{Value: id * 10}
		}
	}()
	return out
}

// --- First-success: take the first result that succeeds ---

func firstSuccess(ids []int) (int, error) {
	results := make(chan Result, len(ids))

	for _, id := range ids {
		id := id
		go func() {
			r := <-fetchData(id)
			results <- r
		}()
	}

	for range ids {
		r := <-results
		if r.Err == nil {
			return r.Value, nil
		}
	}
	return 0, errors.New("all services failed")
}

// --- Collect-all: gather every result, report errors separately ---

func collectAll(ids []int) ([]int, []error) {
	type indexed struct {
		Result
		id int
	}

	ch := make(chan indexed, len(ids))
	var wg sync.WaitGroup

	for _, id := range ids {
		wg.Add(1)
		id := id
		go func() {
			defer wg.Done()
			r := <-fetchData(id)
			ch <- indexed{r, id}
		}()
	}

	go func() {
		wg.Wait()
		close(ch)
	}()

	var values []int
	var errs []error
	for r := range ch {
		if r.Err != nil {
			errs = append(errs, fmt.Errorf("id %d: %w", r.id, r.Err))
		} else {
			values = append(values, r.Value)
		}
	}
	return values, errs
}

func main() {
	rand.Seed(time.Now().UnixNano())

	fmt.Println("=== First-success: use the fastest responding service ===")
	val, err := firstSuccess([]int{1, 2, 3, 4, 5})
	if err != nil {
		fmt.Println("  error:", err)
	} else {
		fmt.Println("  first success:", val)
	}

	fmt.Println("\n=== Collect-all: gather results, report errors separately ===")
	values, errs := collectAll([]int{10, 20, 30, 40, 50, 60})
	fmt.Println("  values:", values)
	for _, e := range errs {
		fmt.Println("  error:", e)
	}
}
