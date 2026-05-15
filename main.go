package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const maxResponseBodyRead = 4096

type RequestRecord struct {
	Method        string            `json:"method"`
	URL           string            `json:"url"`
	Headers       map[string]string `json:"headers"`
	Body          string            `json:"body"`
	Timestamp     int64             `json:"timestamp"`
	ExpectedStatus int               `json:"expected_status,omitempty"`
}

type Result struct {
	Method        string        `json:"method"`
	URL           string        `json:"url"`
	StatusCode    int           `json:"status_code"`
	ExpectedStatus int          `json:"expected_status,omitempty"`
	Latency       time.Duration `json:"latency"`
	Success       bool          `json:"success"`
	Error         string        `json:"error,omitempty"`
	Timestamp     int64         `json:"timestamp"`
}

type Statistics struct {
	TotalRequests int                    `json:"total_requests"`
	SuccessCount  int                    `json:"success_count"`
	SuccessRate   float64                `json:"success_rate"`
	StatusCodes   map[int]int            `json:"status_codes"`
	P50Latency    time.Duration          `json:"p50_latency"`
	P95Latency    time.Duration          `json:"p95_latency"`
	P99Latency    time.Duration          `json:"p99_latency"`
	TotalTime     time.Duration          `json:"total_time"`
	AvgQPS        float64                `json:"avg_qps"`
	Results       []Result               `json:"results,omitempty"`
}

type Config struct {
	File        string
	Concurrency int
	Speed       float64
	Output      string
	Mode        string
}

var (
	completed int32
	total     int
	startTime time.Time
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	command := os.Args[1]
	if command != "replay" {
		fmt.Printf("Unknown command: %s\n", command)
		printUsage()
		os.Exit(1)
	}

	config := parseFlags()
	records, err := readTrafficFile(config.File)
	if err != nil {
		fmt.Printf("Error reading traffic file: %v\n", err)
		os.Exit(1)
	}

	if len(records) == 0 {
		fmt.Println("No requests found in traffic file")
		os.Exit(0)
	}

	total = len(records)
	startTime = time.Now()

	go progressReporter()

	var results []Result
	if config.Concurrency > 0 {
		results = concurrentReplay(records, config.Concurrency)
	} else {
		results = sequentialReplay(records, config.Speed)
	}

	stats := calculateStatistics(results, time.Since(startTime))

	printFinalStats(stats)

	if config.Output != "" {
		if err := writeResults(stats, config.Output); err != nil {
			fmt.Printf("Error writing results: %v\n", err)
		}
	}
}

func parseFlags() *Config {
	fs := flag.NewFlagSet("replay", flag.ExitOnError)
	file := fs.String("file", "", "Traffic file path (required)")
	concurrency := fs.Int("concurrency", 0, "Concurrency level (0 for sequential mode)")
	speed := fs.Float64("speed", 1.0, "Playback speed multiplier")
	output := fs.String("output", "", "Output JSON file path")

	fs.Parse(os.Args[2:])

	if *file == "" {
		fmt.Println("Error: --file is required")
		fs.Usage()
		os.Exit(1)
	}

	return &Config{
		File:        *file,
		Concurrency: *concurrency,
		Speed:       *speed,
		Output:      *output,
	}
}

func printUsage() {
	fmt.Println("HTTP Traffic Replay Tool")
	fmt.Println("Usage: go run main.go replay --file <traffic.json> [options]")
	fmt.Println("\nOptions:")
	fmt.Println("  --file <path>        Traffic file path (required)")
	fmt.Println("  --concurrency <N>    Concurrent replay with N workers")
	fmt.Println("  --speed <factor>     Playback speed multiplier (default: 1.0)")
	fmt.Println("  --output <path>      Write results to JSON file")
	fmt.Println("\nExamples:")
	fmt.Println("  go run main.go replay --file traffic.json")
	fmt.Println("  go run main.go replay --file traffic.json --concurrency 10")
	fmt.Println("  go run main.go replay --file traffic.json --speed 2.0 --output results.json")
}

func readTrafficFile(path string) ([]RequestRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var records []RequestRecord
	scanner := bufio.NewScanner(file)
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		var record RequestRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			return nil, fmt.Errorf("line %d: %v", lineNum, err)
		}
		records = append(records, record)
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	sort.Slice(records, func(i, j int) bool {
		return records[i].Timestamp < records[j].Timestamp
	})

	return records, nil
}

func sendRequest(record RequestRecord) Result {
	result := Result{
		Method:         record.Method,
		URL:            record.URL,
		ExpectedStatus: record.ExpectedStatus,
		Timestamp:      time.Now().Unix(),
	}

	start := time.Now()

	var body io.Reader
	if record.Body != "" {
		body = strings.NewReader(record.Body)
	}

	req, err := http.NewRequest(record.Method, record.URL, body)
	if err != nil {
		result.Error = err.Error()
		result.Success = false
		result.Latency = time.Since(start)
		return result
	}

	for key, value := range record.Headers {
		req.Header.Set(key, value)
	}

	if record.Body != "" && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}

	client := &http.Client{
		Timeout: 30 * time.Second,
	}

	resp, err := client.Do(req)
	if err != nil {
		result.Error = err.Error()
		result.Success = false
		result.Latency = time.Since(start)
		return result
	}
	defer resp.Body.Close()

	buf := make([]byte, maxResponseBodyRead)
	n, err := io.ReadFull(resp.Body, buf)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		n = 0
	}
	if n > 0 {
		buf = buf[:n]
	}
	io.Copy(io.Discard, resp.Body)

	result.StatusCode = resp.StatusCode
	result.Latency = time.Since(start)

	if record.ExpectedStatus > 0 {
		result.Success = resp.StatusCode == record.ExpectedStatus
	} else {
		result.Success = resp.StatusCode >= 200 && resp.StatusCode < 300
	}

	return result
}

func sequentialReplay(records []RequestRecord, speed float64) []Result {
	results := make([]Result, 0, len(records))

	for i, record := range records {
		if i > 0 {
			intervalMs := record.Timestamp - records[i-1].Timestamp
			if intervalMs > 0 {
				sleepTime := time.Duration(float64(intervalMs)/speed) * time.Millisecond
				time.Sleep(sleepTime)
			}
		}

		result := sendRequest(record)
		results = append(results, result)
		atomic.AddInt32(&completed, 1)
	}

	return results
}

func concurrentReplay(records []RequestRecord, concurrency int) []Result {
	results := make([]Result, len(records))
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup

	for i := range records {
		sem <- struct{}{}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()

			result := sendRequest(records[idx])
			results[idx] = result
			atomic.AddInt32(&completed, 1)
		}(i)
	}

	wg.Wait()
	close(sem)

	return results
}

func progressReporter() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	prevCompleted := int32(0)

	for range ticker.C {
		current := atomic.LoadInt32(&completed)
		qps := current - prevCompleted
		prevCompleted = current

		elapsed := time.Since(startTime).Seconds()
		avgQps := float64(current) / elapsed

		fmt.Printf("\rCompleted: %d/%d | Current QPS: %d | Avg QPS: %.2f | Elapsed: %.1fs",
			current, total, qps, avgQps, elapsed)

		if int(current) >= total {
			fmt.Println()
			return
		}
	}
}

func calculateStatistics(results []Result, totalTime time.Duration) Statistics {
	stats := Statistics{
		TotalRequests: len(results),
		StatusCodes:   make(map[int]int),
		Results:       results,
		TotalTime:     totalTime,
	}

	latencies := make([]time.Duration, 0, len(results))

	for _, result := range results {
		if result.Success {
			stats.SuccessCount++
		}
		stats.StatusCodes[result.StatusCode]++
		if result.Latency > 0 {
			latencies = append(latencies, result.Latency)
		}
	}

	if stats.TotalRequests > 0 {
		stats.SuccessRate = float64(stats.SuccessCount) / float64(stats.TotalRequests) * 100
		stats.AvgQPS = float64(stats.TotalRequests) / totalTime.Seconds()
	}

	sort.Slice(latencies, func(i, j int) bool {
		return latencies[i] < latencies[j]
	})

	if len(latencies) > 0 {
		stats.P50Latency = percentile(latencies, 50)
		stats.P95Latency = percentile(latencies, 95)
		stats.P99Latency = percentile(latencies, 99)
	}

	return stats
}

func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := (p * len(sorted)) / 100
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func printFinalStats(stats Statistics) {
	fmt.Println("\n" + strings.Repeat("=", 60))
	fmt.Println("Playback Complete!")
	fmt.Println(strings.Repeat("=", 60))
	fmt.Printf("Total Requests:    %d\n", stats.TotalRequests)
	fmt.Printf("Successful:        %d (%.2f%%)\n", stats.SuccessCount, stats.SuccessRate)
	fmt.Printf("Total Time:        %v\n", stats.TotalTime.Round(time.Millisecond))
	fmt.Printf("Average QPS:       %.2f\n", stats.AvgQPS)
	fmt.Printf("Note:              Response body truncated to 4096 bytes for comparison\n")
	fmt.Println("\nLatency Distribution:")
	fmt.Printf("  P50:               %v\n", stats.P50Latency.Round(time.Millisecond))
	fmt.Printf("  P95:               %v\n", stats.P95Latency.Round(time.Millisecond))
	fmt.Printf("  P99:               %v\n", stats.P99Latency.Round(time.Millisecond))
	fmt.Println("\nStatus Code Distribution:")
	
	codes := make([]int, 0, len(stats.StatusCodes))
	for code := range stats.StatusCodes {
		codes = append(codes, code)
	}
	sort.Ints(codes)
	
	for _, code := range codes {
		count := stats.StatusCodes[code]
		pct := float64(count) / float64(stats.TotalRequests) * 100
		fmt.Printf("  %d:               %d (%.1f%%)\n", code, count, pct)
	}
	fmt.Println(strings.Repeat("=", 60))
}

func writeResults(stats Statistics, path string) error {
	data, err := json.MarshalIndent(stats, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0644)
}