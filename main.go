package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

const MAX_QUEUE_SIZE = 4
const MAX_LOG_SIZE = 10

var QueueFullError = errors.New("Queue is full")
var OversizedRequestError = errors.New("Oversized request")

var (
	queue = make(chan *Job, MAX_QUEUE_SIZE)
	jobs  = map[string]*Job{}
	mu    sync.Mutex
)

func enqueue(job *Job) error {
	select {
	case queue <- job:
		return nil
	default:
		return QueueFullError
	}
}

func processQueue(ctx context.Context) {
	for {
		select {
		case job, ok := <-queue:
			if !ok {
				return
			}

			mu.Lock()
			if job.Status == Canceled {
				mu.Unlock()
				continue
			}

			job.Status = Running
			mu.Unlock()

			result := processLogs(ctx, job.logLines)

			if result == nil {
				continue
			}

			mu.Lock()

			if job.Status == Canceled {
				mu.Unlock()
				continue
			}

			job.Status = Success
			job.Result = result
			mu.Unlock()

		case <-ctx.Done():
			return
		}
	}
}

type Status uint8

const (
	Queued Status = iota
	Running
	Success
	Failed
	Canceled
)

var statusName = map[Status]string{
	Queued:   "queued",
	Running:  "running",
	Success:  "success",
	Failed:   "failed",
	Canceled: "canceled",
}

func (s Status) MarshalJSON() ([]byte, error) {
	return json.Marshal(s)
}

// TODO(fcasibu): job context
type Job struct {
	ID     string         `json:"id"`
	Status Status         `json:"status"`
	Result *ProcessedLogs `json:"result,omitempty"`

	logLines []string
}

type ProcessedLogs struct {
	LogLevelCount      map[string]uint16 `json:"counts_by_level"`
	MalformedLines     uint16            `json:"malformed_lines"`
	MostFrequentErrors []string          `json:"most_frequent_errors"`
}

func processLogs(ctx context.Context, lines []string) *ProcessedLogs {
	processed := ProcessedLogs{
		LogLevelCount:  map[string]uint16{},
		MalformedLines: 0,
	}

	frequentErrors := map[string]uint16{}

	for _, line := range lines {
		select {
		case <-ctx.Done():
			return nil

		default:
			level, rest, found := strings.Cut(line, " ")
			if !found {
				processed.MalformedLines += 1
				continue
			}

			switch level {
			case "ERROR":
				frequentErrors[rest] += 1
				processed.LogLevelCount[level] += 1
			case "WARN", "DEBUG", "INFO":
				processed.LogLevelCount[level] += 1

			default:
				processed.MalformedLines += 1
			}
		}
	}

	time.Sleep(rand.N(5 * time.Second))
	sortedFrequentErrors := slices.Collect(maps.Keys(frequentErrors))
	slices.SortFunc(sortedFrequentErrors, func(a, b string) int {
		return cmp.Compare(frequentErrors[b], frequentErrors[a])
	})
	processed.MostFrequentErrors = sortedFrequentErrors[:min(5, len(sortedFrequentErrors))]

	return &processed
}

func decodeBody(body io.ReadCloser) ([]string, error) {
	decoder := json.NewDecoder(body)
	var logLines []string
	err := decoder.Decode(&logLines)

	if err != nil {
		return nil, err
	}

	if len(logLines) >= MAX_LOG_SIZE {
		return nil, OversizedRequestError
	}

	return logLines, nil
}

func main() {
	fmt.Println("Hello, World!")

	// TODO(fcasibu): DELETE route, waitgroup, cancel context
	ctx, _ := context.WithCancel(context.Background())

	http.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		logLines, err := decodeBody(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		mu.Lock()
		id := len(jobs)
		job := &Job{
			ID:     fmt.Sprintf("job-%d", id),
			Status: Queued,

			logLines: logLines,
		}

		jobs[job.ID] = job

		if err := enqueue(job); err != nil {
			delete(jobs, job.ID)
			mu.Unlock()

			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}

		mu.Unlock()

		w.WriteHeader(http.StatusAccepted)
		json.NewEncoder(w).Encode(map[string]string{"id": job.ID})
	})

	http.HandleFunc("GET /jobs", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		response := []Job{}

		for _, job := range jobs {
			response = append(response, *job)
		}
		mu.Unlock()

		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(response)
	})

	http.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		jobId := r.PathValue("id")
		if jobId == "" {
			http.Error(w, "Missing job ID", http.StatusBadRequest)
			return
		}

		mu.Lock()
		if jobs[jobId] == nil {
			mu.Unlock()
			http.Error(w, "Job not found", http.StatusNotFound)
			return
		}

		jobSnapshot := *jobs[jobId]
		mu.Unlock()

		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(jobSnapshot)
	})

	for range 2 {
		go processQueue(ctx)
	}

	log.Fatal(http.ListenAndServe(":8080", nil))
}
