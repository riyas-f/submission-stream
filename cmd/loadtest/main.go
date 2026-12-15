// Command loadtest sends POST /submissions requests, some of them repeats,
// and checks that the database stored each unique submission exactly once.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	mathrand "math/rand"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

const defaultDatabaseURL = "postgres://app:app@localhost:5433/submissions?sslmode=disable"

func main() {
	dbDefault := os.Getenv("DATABASE_URL")
	if dbDefault == "" {
		dbDefault = defaultDatabaseURL
	}

	baseURL := flag.String("url", "http://localhost:8080", "base URL of the API")
	dbURL := flag.String("db", dbDefault, "Postgres URL, used for the count check")
	total := flag.Int("total", 100000, "total requests to send")
	dupes := flag.Int("dupes", 20000, "how many of the requests repeat an earlier one")
	workers := flag.Int("workers", 200, "concurrent workers")
	forms := flag.Int("forms", 20, "number of form ids to spread requests across")
	flag.Parse()

	unique := *total - *dupes
	if unique <= 0 || *dupes < 0 || *workers <= 0 || *forms <= 0 {
		fmt.Fprintln(os.Stderr, "invalid flags: need total > dupes >= 0, workers > 0, forms > 0")
		os.Exit(2)
	}

	ctx := context.Background()
	db, err := pgx.Connect(ctx, *dbURL)
	if err != nil {
		fmt.Fprintln(os.Stderr, "connect to database:", err)
		os.Exit(1)
	}
	defer db.Close(ctx)

	before, err := countSubmissions(ctx, db)
	if err != nil {
		fmt.Fprintln(os.Stderr, "count before:", err)
		os.Exit(1)
	}

	bodies := buildRequests(unique, *dupes, *forms)
	fmt.Printf("Sending %d requests (%d unique, %d repeats) with %d workers to %s\n",
		*total, unique, *dupes, *workers, *baseURL)

	res := run(*baseURL+"/submissions", bodies, *workers)

	after, err := countSubmissions(ctx, db)
	if err != nil {
		fmt.Fprintln(os.Stderr, "count after:", err)
		os.Exit(1)
	}

	if !report(res, unique, before, after) {
		os.Exit(1)
	}
}

// buildRequests returns the JSON bodies to send: `unique` different
// submissions plus `dupes` exact copies of earlier ones, in random order.
func buildRequests(unique, dupes, forms int) [][]byte {
	// A random id per run keeps keys from colliding with an earlier run,
	// so the test can be repeated without wiping the table.
	runID := randomID()

	bodies := make([][]byte, 0, unique+dupes)
	for i := 0; i < unique; i++ {
		body := fmt.Sprintf(
			`{"form_id":"form-%02d","idempotency_key":"%s-%d","email":"user%d@example.com","data":{"name":"User %d","message":"Hello"}}`,
			i%forms+1, runID, i, i, i)
		bodies = append(bodies, []byte(body))
	}
	// A repeat is the same body with the same key, like a client retrying.
	for i := 0; i < dupes; i++ {
		bodies = append(bodies, bodies[mathrand.Intn(unique)])
	}
	// Shuffle so repeats are mixed in, and some arrive at the same moment as their original.
	mathrand.Shuffle(len(bodies), func(i, j int) { bodies[i], bodies[j] = bodies[j], bodies[i] })
	return bodies
}

type result struct {
	sent      int
	created   int64 // 201: stored
	duplicate int64 // 200: key seen before, existing row returned
	errors    int64 // anything else
	samples   []string
	elapsed   time.Duration
	latencies []time.Duration
}

// run sends every body once, using a fixed pool of workers.
func run(url string, bodies [][]byte, workers int) result {
	// One shared client. Keeping as many idle connections as there are workers
	// means each worker reuses its connection instead of opening a new one per request.
	client := &http.Client{
		Timeout: 60 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        workers,
			MaxIdleConnsPerHost: workers,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	var created, duplicate, failed, done atomic.Int64
	var mu sync.Mutex
	var samples []string
	fail := func(msg string) {
		failed.Add(1)
		mu.Lock()
		if len(samples) < 5 {
			samples = append(samples, msg)
		}
		mu.Unlock()
	}

	// Each job is an index, and each index is handled by exactly one worker,
	// so writing latencies[i] needs no lock.
	latencies := make([]time.Duration, len(bodies))
	jobs := make(chan int, workers)

	var wg sync.WaitGroup
	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				t0 := time.Now()
				status, err := post(client, url, bodies[i])
				latencies[i] = time.Since(t0)

				switch {
				case err != nil:
					fail(err.Error())
				case status == http.StatusCreated:
					created.Add(1)
				case status == http.StatusOK:
					duplicate.Add(1)
				default:
					fail(fmt.Sprintf("unexpected status %d", status))
				}

				if n := done.Add(1); n%10000 == 0 {
					fmt.Printf("  %d / %d\n", n, len(bodies))
				}
			}
		}()
	}
	for i := range bodies {
		jobs <- i
	}
	close(jobs)
	wg.Wait()

	return result{
		sent:      len(bodies),
		created:   created.Load(),
		duplicate: duplicate.Load(),
		errors:    failed.Load(),
		samples:   samples,
		elapsed:   time.Since(start),
		latencies: latencies,
	}
}

func post(client *http.Client, url string, body []byte) (int, error) {
	resp, err := client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	// Read the body to the end before closing, otherwise the connection is not reused.
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode, nil
}

// report prints the results and returns true if the run passed.
func report(res result, unique int, before, after int64) bool {
	sort.Slice(res.latencies, func(i, j int) bool { return res.latencies[i] < res.latencies[j] })

	fmt.Println()
	fmt.Println("Load test results")
	fmt.Printf("  Requests sent:        %d\n", res.sent)
	fmt.Printf("  Stored (201):         %d\n", res.created)
	fmt.Printf("  Duplicates (200):     %d\n", res.duplicate)
	fmt.Printf("  Errors:               %d\n", res.errors)
	for _, s := range res.samples {
		fmt.Printf("    e.g. %s\n", s)
	}
	fmt.Printf("  Elapsed:              %s\n", res.elapsed.Round(time.Millisecond))
	fmt.Printf("  Throughput:           %.0f req/s\n", float64(res.sent)/res.elapsed.Seconds())
	fmt.Printf("  Latency p50/p95/p99:  %s / %s / %s\n",
		percentile(res.latencies, 50), percentile(res.latencies, 95), percentile(res.latencies, 99))
	// The slowest request shows whether the machine or the database stalled during the run.
	fmt.Printf("  Slowest request:      %s\n", percentile(res.latencies, 100))

	fmt.Println()
	fmt.Println("Database check")
	fmt.Printf("  SELECT count(*) FROM submissions: %d\n", after)
	fmt.Printf("  Rows added by this run:           %d (expected %d)\n", after-before, unique)
	if before != 0 {
		fmt.Printf("  Note: the table already held %d rows before this run.\n", before)
	}

	// All three must hold: the API said "stored" once per unique key, nothing
	// failed, and the database really gained exactly that many rows.
	var problems []string
	if res.created != int64(unique) {
		problems = append(problems, fmt.Sprintf("201 responses = %d, expected %d", res.created, unique))
	}
	if res.errors != 0 {
		problems = append(problems, fmt.Sprintf("%d requests failed", res.errors))
	}
	if after-before != int64(unique) {
		problems = append(problems, fmt.Sprintf("rows added = %d, expected %d", after-before, unique))
	}

	if len(problems) == 0 {
		fmt.Println("  PASS: every unique submission was stored exactly once")
		return true
	}
	for _, p := range problems {
		fmt.Printf("  FAIL: %s\n", p)
	}
	return false
}

// percentile expects a sorted slice.
func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := len(sorted) * p / 100
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i].Round(10 * time.Microsecond)
}

func countSubmissions(ctx context.Context, db *pgx.Conn) (int64, error) {
	var n int64
	err := db.QueryRow(ctx, `SELECT count(*) FROM submissions`).Scan(&n)
	return n, err
}

func randomID() string {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		// Fall back to the clock. Uniqueness per run is all that matters.
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}
