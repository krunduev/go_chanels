// Pipeline: chain of stages connected by channels.
// Each stage reads from its input, transforms data, writes to its output.
// Cancellation propagates via done channel — all stages stop cleanly.
//
// go run 02_pipeline.go
package main

import (
	"fmt"
	"math"
)

// generate feeds numbers into the pipeline.
func generate(done <-chan struct{}, nums ...int) <-chan int {
	out := make(chan int)
	go func() {
		defer close(out)
		for _, n := range nums {
			select {
			case out <- n:
			case <-done:
				return
			}
		}
	}()
	return out
}

// square multiplies each value by itself.
func square(done <-chan struct{}, in <-chan int) <-chan int {
	out := make(chan int)
	go func() {
		defer close(out)
		for n := range in {
			select {
			case out <- n * n:
			case <-done:
				return
			}
		}
	}()
	return out
}

// isPrime filters out non-prime numbers.
func isPrime(n int) bool {
	if n < 2 {
		return false
	}
	for i := 2; i <= int(math.Sqrt(float64(n))); i++ {
		if n%i == 0 {
			return false
		}
	}
	return true
}

func filterPrime(done <-chan struct{}, in <-chan int) <-chan int {
	out := make(chan int)
	go func() {
		defer close(out)
		for n := range in {
			if !isPrime(n) {
				continue
			}
			select {
			case out <- n:
			case <-done:
				return
			}
		}
	}()
	return out
}

// --- Fan-out: spread work across N workers ---

func fanOut(done <-chan struct{}, in <-chan int, workers int) []<-chan int {
	outputs := make([]<-chan int, workers)
	for i := range workers {
		outputs[i] = square(done, in) // each worker reads from shared channel
	}
	return outputs
}

// --- Fan-in: merge N channels into one ---

func fanIn(done <-chan struct{}, channels ...<-chan int) <-chan int {
	merged := make(chan int)
	var forwarders int

	forward := func(ch <-chan int) {
		defer func() {
			forwarders--
			if forwarders == 0 {
				close(merged)
			}
		}()
		for n := range ch {
			select {
			case merged <- n:
			case <-done:
				return
			}
		}
	}

	forwarders = len(channels)
	for _, ch := range channels {
		go forward(ch)
	}
	return merged
}

func main() {
	done := make(chan struct{})
	defer close(done)

	// filter primes first, then square them
	fmt.Println("=== Pipeline: generate → filter primes → square ===")
	nums := generate(done, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)
	primes := filterPrime(done, nums)
	squares := square(done, primes)

	for s := range squares {
		fmt.Printf("  prime² = %d\n", s)
	}

	// Fan-out / fan-in demo
	fmt.Println("\n=== Fan-out / Fan-in: 3 workers process numbers in parallel ===")
	done2 := make(chan struct{})
	defer close(done2)

	src := generate(done2, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)
	workers := fanOut(done2, src, 3)
	results := fanIn(done2, workers...)

	for r := range results {
		fmt.Printf("  result: %d\n", r)
	}
}
