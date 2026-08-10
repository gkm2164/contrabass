package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

var client = &http.Client{
	Timeout: 5 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        200,
		MaxIdleConnsPerHost: 200,
		IdleConnTimeout:     30 * time.Second,
	},
}

func main() {
	target := "localhost:8080"
	if len(os.Args) > 1 {
		target = os.Args[1]
	}
	fmt.Printf("=== Contrabass Benchmark ===\nTarget: %s\n\n", target)

	// Setup
	post(target, "/db/bench")
	post(target, "/db/bench/items")

	// Seed
	fmt.Println("--- Seeding 100 documents ---")
	for i := 0; i < 100; i++ {
		put(target, fmt.Sprintf("item-%d", i), fmt.Sprintf(`{"id":%d}`, i))
	}
	fmt.Println("Done.\n")

	// Test 1: Write throughput (varying concurrency)
	fmt.Println("=== Write Throughput ===")
	for _, conc := range []int{1, 10, 25, 50} {
		rps, errs := writeTest(target, 500, conc)
		fmt.Printf("  conc=%2d: %7.0f write/s  (errors: %d)\n", conc, rps, errs)
	}

	// Test 2: Read throughput
	fmt.Println("\n=== Read Throughput ===")
	for _, conc := range []int{1, 10, 25, 50} {
		rps := readTest(target, 500, conc)
		fmt.Printf("  conc=%2d: %7.0f read/s\n", conc, rps)
	}

	// Test 3: Mixed
	fmt.Println("\n=== Mixed (90%R / 10%W) ===")
	for _, conc := range []int{1, 10, 25, 50} {
		rps, w := mixedTest(target, 500, conc)
		fmt.Printf("  conc=%2d: %7.0f ops/s  (%d writes)\n", conc, rps, w)
	}

	// Test 4: Correctness - monotonic counter
	fmt.Println("\n=== Correctness: Monotonic Counter (3s) ===")
	post(target, "/db/bench/counters")
	violations, writes, reads := monotonicTest(target, 3*time.Second)
	fmt.Printf("  %d writes, %d reads, %d violations\n", writes, reads, violations)
	if violations == 0 {
		fmt.Println("  ✅ PASSED")
	} else {
		fmt.Println("  ❌ FAILED")
	}

	// Status
	fmt.Println("\n=== Final Status ===")
	resp, _ := client.Get(fmt.Sprintf("http://%s/status", target))
	if resp != nil {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var pretty map[string]interface{}
		json.Unmarshal(body, &pretty)
		out, _ := json.MarshalIndent(pretty, "  ", "  ")
		fmt.Printf("  %s\n", string(out))
	}
}

func writeTest(target string, n int, concurrency int) (float64, int) {
	var wg sync.WaitGroup
	sem := make(chan struct{}, concurrency)
	var completed, errors int64

	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			if putErr(target, fmt.Sprintf("w-%d", idx), fmt.Sprintf(`{"i":%d}`, idx)) != nil {
				atomic.AddInt64(&errors, 1)
			} else {
				atomic.AddInt64(&completed, 1)
			}
		}(i)
	}
	wg.Wait()
	return float64(completed) / time.Since(start).Seconds(), int(errors)
}

func readTest(target string, n int, concurrency int) float64 {
	var wg sync.WaitGroup
	sem := make(chan struct{}, concurrency)
	var completed int64

	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			get(target, fmt.Sprintf("item-%d", idx%100))
			atomic.AddInt64(&completed, 1)
		}(i)
	}
	wg.Wait()
	return float64(completed) / time.Since(start).Seconds()
}

func mixedTest(target string, n int, concurrency int) (float64, int) {
	var wg sync.WaitGroup
	sem := make(chan struct{}, concurrency)
	var completed, writes int64

	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			if idx%10 == 0 {
				put(target, fmt.Sprintf("m-%d", idx), fmt.Sprintf(`{"i":%d}`, idx))
				atomic.AddInt64(&writes, 1)
			} else {
				get(target, fmt.Sprintf("item-%d", idx%100))
			}
			atomic.AddInt64(&completed, 1)
		}(i)
	}
	wg.Wait()
	return float64(completed) / time.Since(start).Seconds(), int(writes)
}

func monotonicTest(target string, dur time.Duration) (int, int, int) {
	put(target, "ctr", `{"v":0}`)
	// Use counters table
	putTo(target, "/db/bench/counters/ctr", `{"v":0}`)

	var done, totalW, totalR, violations int64

	// Writer
	go func() {
		v := 0
		for atomic.LoadInt64(&done) == 0 {
			v++
			putTo(target, "/db/bench/counters/ctr", fmt.Sprintf(`{"v":%d}`, v))
			atomic.AddInt64(&totalW, 1)
			time.Sleep(5 * time.Millisecond)
		}
	}()

	// Readers
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			last := -1
			deadline := time.Now().Add(dur)
			for time.Now().Before(deadline) {
				val := getCounter(target)
				atomic.AddInt64(&totalR, 1)
				if val < last {
					atomic.AddInt64(&violations, 1)
				}
				if val > last {
					last = val
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()
	}

	time.Sleep(dur)
	atomic.StoreInt64(&done, 1)
	wg.Wait()

	return int(violations), int(totalW), int(totalR)
}

// --- Helpers ---

func post(target, path string) {
	resp, err := client.Post(fmt.Sprintf("http://%s%s", target, path), "", nil)
	if err == nil {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}

func put(target, key, value string) {
	putTo(target, fmt.Sprintf("/db/bench/items/%s", key), value)
}

func putErr(target, key, value string) error {
	return putToErr(target, fmt.Sprintf("/db/bench/items/%s", key), value)
}

func putTo(target, path, value string) {
	putToErr(target, path, value)
}

func putToErr(target, path, value string) error {
	req, _ := http.NewRequest("PUT", fmt.Sprintf("http://%s%s", target, path), bytes.NewBufferString(value))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

func get(target, key string) string {
	resp, err := client.Get(fmt.Sprintf("http://%s/db/bench/items/%s", target, key))
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return string(body)
}

func getCounter(target string) int {
	resp, err := client.Get(fmt.Sprintf("http://%s/db/bench/counters/ctr", target))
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
