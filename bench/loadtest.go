package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

var client = &http.Client{Timeout: 5 * time.Second}

func main() {
	nodes := []string{"localhost:9001", "localhost:9002", "localhost:9003"}

	// Find leader
	leader := findLeader(nodes)
	if leader == "" {
		fmt.Println("ERROR: no leader found")
		return
	}
	fmt.Printf("Leader: %s\n\n", leader)

	// Setup: create db/table
	setup(leader)

	// Seed data
	fmt.Println("=== Seeding 100 documents ===")
	for i := 0; i < 100; i++ {
		put(leader, fmt.Sprintf("item-%d", i), fmt.Sprintf(`{"id":%d,"data":"value-%d"}`, i, i))
	}
	fmt.Println("Seeded 100 docs.\n")

	// --- Test 1: Throughput comparison ---
	fmt.Println("=== Test 1: Read Throughput ===")
	fmt.Println("--- Leader-only reads (1000 req, 10 concurrent) ---")
	leaderRPS := throughputTest([]string{leader}, 1000, 10)
	fmt.Printf("  Result: %.0f req/s\n\n", leaderRPS)

	fmt.Println("--- Distributed reads (1000 req, 10 concurrent, 3 nodes) ---")
	distRPS := throughputTest(nodes, 1000, 10)
	fmt.Printf("  Result: %.0f req/s\n", distRPS)
	fmt.Printf("  Speedup: %.2fx\n\n", distRPS/leaderRPS)

	// --- Test 2: Correctness under concurrent read+write ---
	fmt.Println("=== Test 2: Serialization Correctness ===")
	fmt.Println("  Writer: incrementing counter every 5ms")
	fmt.Println("  Readers: 10 goroutines reading from all nodes")
	fmt.Println("  Duration: 3 seconds")
	fmt.Println("  Checking: monotonic read (no value regression)")
	fmt.Println()

	violations := correctnessTest(leader, nodes, 3*time.Second)
	if violations == 0 {
		fmt.Println("  ✅ PASSED: 0 monotonic read violations")
	} else {
		fmt.Printf("  ❌ FAILED: %d monotonic read violations\n", violations)
	}

	// --- Test 3: Mixed workload ---
	fmt.Println("\n=== Test 3: Mixed Workload (90% read, 10% write) ===")
	mixedRPS, mixedWrites := mixedTest(leader, nodes, 2000, 10)
	fmt.Printf("  Total: %.0f req/s (%d writes, rest reads)\n", mixedRPS, mixedWrites)
}

// --- Throughput test ---

func throughputTest(targets []string, totalReqs int, concurrency int) float64 {
	var wg sync.WaitGroup
	sem := make(chan struct{}, concurrency)
	var completed int64

	start := time.Now()

	for i := 0; i < totalReqs; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()

			node := targets[idx%len(targets)]
			key := fmt.Sprintf("item-%d", idx%100)
			get(node, key)
			atomic.AddInt64(&completed, 1)
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(start)
	return float64(completed) / elapsed.Seconds()
}

// --- Correctness test ---

func correctnessTest(leader string, nodes []string, duration time.Duration) int {
	// Counter key
	put(leader, "counter", `{"v":0}`)

	var writerDone int64
	var totalWrites int64
	var totalReads int64
	var violations int64

	// Writer goroutine
	go func() {
		v := 0
		for atomic.LoadInt64(&writerDone) == 0 {
			v++
			put(leader, "counter", fmt.Sprintf(`{"v":%d}`, v))
			atomic.AddInt64(&totalWrites, 1)
			time.Sleep(5 * time.Millisecond)
		}
	}()

	// Reader goroutines
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			lastSeen := -1
			deadline := time.Now().Add(duration)

			for time.Now().Before(deadline) {
				node := nodes[int(atomic.LoadInt64(&totalReads))%len(nodes)]
				val := getCounter(node)
				atomic.AddInt64(&totalReads, 1)

				if val < lastSeen {
					// Monotonic read violation!
					atomic.AddInt64(&violations, 1)
					fmt.Printf("    VIOLATION reader-%d: saw %d after %d (node %s)\n", id, val, lastSeen, node)
				}
				if val > lastSeen {
					lastSeen = val
				}
				time.Sleep(2 * time.Millisecond)
			}
		}(i)
	}

	time.Sleep(duration)
	atomic.StoreInt64(&writerDone, 1)
	wg.Wait()

	fmt.Printf("  Writes: %d, Reads: %d\n", atomic.LoadInt64(&totalWrites), atomic.LoadInt64(&totalReads))
	return int(atomic.LoadInt64(&violations))
}

// --- Mixed workload test ---

func mixedTest(leader string, nodes []string, totalReqs int, concurrency int) (float64, int) {
	var wg sync.WaitGroup
	sem := make(chan struct{}, concurrency)
	var completed int64
	var writes int64

	start := time.Now()

	for i := 0; i < totalReqs; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()

			if idx%10 == 0 {
				// 10% write
				put(leader, fmt.Sprintf("mixed-%d", idx), fmt.Sprintf(`{"i":%d}`, idx))
				atomic.AddInt64(&writes, 1)
			} else {
				// 90% read (distributed)
				node := nodes[idx%len(nodes)]
				get(node, fmt.Sprintf("item-%d", idx%100))
			}
			atomic.AddInt64(&completed, 1)
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(start)
	return float64(completed) / elapsed.Seconds(), int(atomic.LoadInt64(&writes))
}

// --- Helpers ---

func findLeader(nodes []string) string {
	for _, n := range nodes {
		resp, err := client.Get(fmt.Sprintf("http://%s/status", n))
		if err != nil {
			continue
		}
		defer resp.Body.Close()
		var status map[string]interface{}
		json.NewDecoder(resp.Body).Decode(&status)
		if status["role"] == "leader" {
			return n
		}
	}
	return ""
}

func setup(leader string) {
	// Create db + table (ignore errors if exist)
	post(leader, "/db/test")
	post(leader, "/db/test/items")
	post(leader, "/db/test/counters")
}

func put(node, key, value string) {
	url := fmt.Sprintf("http://%s/db/test/items/%s", node, key)
	req, _ := http.NewRequest("PUT", url, bytes.NewBufferString(value))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}

func get(node, key string) string {
	url := fmt.Sprintf("http://%s/db/test/items/%s", node, key)
	resp, err := client.Get(url)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return string(body)
}

func getCounter(node string) int {
	url := fmt.Sprintf("http://%s/db/test/items/counter", node)
	resp, err := client.Get(url)
	if err != nil {
		return -1
	}
	defer resp.Body.Close()
	var doc struct {
		V int `json:"v"`
	}
	json.NewDecoder(resp.Body).Decode(&doc)
	return doc.V
}

func post(node, path string) {
	resp, err := client.Post(fmt.Sprintf("http://%s%s", node, path), "", nil)
	if err != nil {
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}
