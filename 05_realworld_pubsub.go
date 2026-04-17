// Real-world: pub/sub event bus using channels.
// Publisher sends events; multiple subscribers receive copies independently.
// Slow subscribers don't block the publisher — they get a "lag" warning.
//
// go run 05_realworld_pubsub.go
package main

import (
	"fmt"
	"sync"
	"time"
)

type Event struct {
	Topic   string
	Payload any
}

type Bus struct {
	mu          sync.RWMutex
	subscribers map[string][]chan Event
}

func NewBus() *Bus {
	return &Bus{subscribers: make(map[string][]chan Event)}
}

// Subscribe returns a channel that receives events on the given topic.
// bufSize controls how many events can queue before the subscriber is considered slow.
func (b *Bus) Subscribe(topic string, bufSize int) <-chan Event {
	ch := make(chan Event, bufSize)
	b.mu.Lock()
	b.subscribers[topic] = append(b.subscribers[topic], ch)
	b.mu.Unlock()
	return ch
}

// Publish sends event to all subscribers of the topic.
// Non-blocking: slow subscribers are skipped with a warning.
func (b *Bus) Publish(e Event) {
	b.mu.RLock()
	subs := b.subscribers[e.Topic]
	b.mu.RUnlock()

	for _, ch := range subs {
		select {
		case ch <- e:
		default:
			fmt.Printf("  [WARN] subscriber lagging on topic %q, event dropped\n", e.Topic)
		}
	}
}

// Close drains and closes all subscriber channels.
func (b *Bus) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, subs := range b.subscribers {
		for _, ch := range subs {
			close(ch)
		}
	}
}

func main() {
	bus := NewBus()
	var wg sync.WaitGroup

	// Subscriber 1: fast logger
	orderSub1 := bus.Subscribe("order.created", 10)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for e := range orderSub1 {
			fmt.Printf("  [LOGGER]   order.created → %v\n", e.Payload)
		}
	}()

	// Subscriber 2: slow email service
	orderSub2 := bus.Subscribe("order.created", 2) // tiny buffer — will lag
	wg.Add(1)
	go func() {
		defer wg.Done()
		for e := range orderSub2 {
			time.Sleep(50 * time.Millisecond) // simulate slow SMTP call
			fmt.Printf("  [EMAIL]    sent confirmation for order %v\n", e.Payload)
		}
	}()

	// Subscriber 3: inventory service on different topic
	shipSub := bus.Subscribe("order.shipped", 10)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for e := range shipSub {
			fmt.Printf("  [INVENTORY] stock updated for order %v\n", e.Payload)
		}
	}()

	// Publisher: simulate a burst of orders
	fmt.Println("=== Pub/Sub event bus: order processing pipeline ===\n")
	for i := 1; i <= 6; i++ {
		bus.Publish(Event{"order.created", fmt.Sprintf("#%04d", i)})
		if i%2 == 0 {
			bus.Publish(Event{"order.shipped", fmt.Sprintf("#%04d", i-1)})
		}
		time.Sleep(10 * time.Millisecond)
	}

	time.Sleep(400 * time.Millisecond) // let slow email service catch up
	bus.Close()
	wg.Wait()
	fmt.Println("\nAll events processed.")
}
