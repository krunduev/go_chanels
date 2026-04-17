// Real-world: concurrent web crawler with depth limit and visited set.
// Uses semaphore to cap concurrent requests, channels for task queue.
// Simulates network calls — no real HTTP needed to run.
//
// go run 04_realworld_crawler.go
package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// --- Simulated site graph ---

var siteLinks = map[string][]string{
	"https://example.com":          {"https://example.com/about", "https://example.com/products", "https://example.com/blog"},
	"https://example.com/about":    {"https://example.com", "https://example.com/team"},
	"https://example.com/products": {"https://example.com/products/a", "https://example.com/products/b"},
	"https://example.com/blog":     {"https://example.com/blog/1", "https://example.com/blog/2"},
	"https://example.com/team":     {},
	"https://example.com/products/a": {},
	"https://example.com/products/b": {},
	"https://example.com/blog/1":   {},
	"https://example.com/blog/2":   {},
}

func fetch(url string) ([]string, error) {
	time.Sleep(time.Duration(50+rand.Intn(100)) * time.Millisecond)
	links, ok := siteLinks[url]
	if !ok {
		return nil, fmt.Errorf("404: %s", url)
	}
	return links, nil
}

// --- Crawler ---

type task struct {
	url   string
	depth int
}

type Crawler struct {
	sem     chan struct{} // semaphore: limits concurrent fetches
	visited sync.Map     // thread-safe set of seen URLs
	results chan string   // collected URLs stream
}

func NewCrawler(concurrency int) *Crawler {
	return &Crawler{
		sem:     make(chan struct{}, concurrency),
		results: make(chan string, 100),
	}
}

func (c *Crawler) Crawl(root string, maxDepth int) <-chan string {
	// wg tracks outstanding tasks (not workers).
	// Each task: Add(1) before enqueue, Done() after processing + enqueuing children.
	// This guarantees wg never hits 0 while there's still work in the pipe.
	var wg sync.WaitGroup
	tasks := make(chan task, 200)

	// Fixed pool of workers — they don't own wg themselves.
	const numWorkers = 4
	for range numWorkers {
		go func() {
			for t := range tasks {
				c.sem <- struct{}{} // acquire semaphore slot
				links, err := fetch(t.url)
				<-c.sem             // release slot

				if err != nil {
					fmt.Printf("  [ERR] %s\n", err)
					wg.Done()
					continue
				}
				c.results <- t.url

				if t.depth < maxDepth {
					for _, link := range links {
						if _, loaded := c.visited.LoadOrStore(link, true); !loaded {
							wg.Add(1)                    // add before enqueue
							tasks <- task{link, t.depth + 1}
						}
					}
				}
				wg.Done() // only after all children are enqueued
			}
		}()
	}

	// Seed the first task.
	c.visited.Store(root, true)
	wg.Add(1)
	tasks <- task{root, 0}

	// Close channels once all tasks are processed.
	go func() {
		wg.Wait()
		close(tasks)
		close(c.results)
	}()

	return c.results
}

func main() {
	rand.Seed(time.Now().UnixNano())
	fmt.Println("=== Concurrent crawler: max depth 2, max 3 parallel requests ===\n")

	crawler := NewCrawler(3)
	urls := crawler.Crawl("https://example.com", 2)

	count := 0
	for url := range urls {
		count++
		fmt.Printf("  [CRAWLED] %s\n", url)
	}
	fmt.Printf("\nTotal pages crawled: %d\n", count)
}
