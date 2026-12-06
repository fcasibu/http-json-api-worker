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

var (
	ErrorQueueFull   = errors.New("queue is full")
	ErrorNoValidLogs = errors.New("no valid logs")
)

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
		return ErrorQueueFull
	}
}

func processJob(job *Job) {
	defer job.cancel()

	mu.Lock()

	if job.Status == Canceled || job.ctx.Err() != nil {
		job.Status = Canceled
		mu.Unlock()
		return
	}

	job.Status = Running
	mu.Unlock()

	result, err := processLogs(job.ctx, job.logLines)

	mu.Lock()
	defer mu.Unlock()

	switch {
	case job.Status == Canceled || job.ctx.Err() != nil:
		job.Status = Canceled

	case err != nil:
		job.Status = Failed
		job.Error = err.Error()

	default:
		job.Status = Success
		job.Result = result
	}
}

func processQueue(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}

		select {
		case job, ok := <-queue:
			if !ok {
				return
			}

			processJob(job)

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
	return json.Marshal(statusName[s])
}

type Job struct {
	ID     string         `json:"id"`
	Status Status         `json:"status"`
	Result *ProcessedLogs `json:"result,omitempty"`
	Error  string         `json:"error,omitempty"`

	logLines []string
	ctx      context.Context
	cancel   context.CancelFunc
}

type ProcessedLogs struct {
	LogLevelCount      map[string]int `json:"counts_by_level"`
	MalformedLines     int            `json:"malformed_lines"`
	MostFrequentErrors []string       `json:"most_frequent_errors"`
}

func processLogs(ctx context.Context, lines []string) (*ProcessedLogs, error) {
	processed := ProcessedLogs{
		LogLevelCount:  map[string]int{},
		MalformedLines: 0,
	}

	frequentErrors := map[string]int{}

	for _, line := range lines {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		level, rest, found := strings.Cut(line, " ")
		if !found {
			processed.MalformedLines++
			continue
		}

		switch level {
		case "ERROR":
			frequentErrors[rest]++
			processed.LogLevelCount[level]++

		case "WARN", "DEBUG", "INFO":
			processed.LogLevelCount[level]++

		default:
			processed.MalformedLines++
		}
	}

	if len(processed.LogLevelCount) == 0 {
		return nil, ErrorNoValidLogs
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()

	case <-time.After(rand.N(20 * time.Second)):
	}

	sortedFrequentErrors := slices.Collect(maps.Keys(frequentErrors))
	slices.SortFunc(sortedFrequentErrors, func(a, b string) int {
		if c := cmp.Compare(frequentErrors[b], frequentErrors[a]); c != 0 {
			return c
		}

		return cmp.Compare(a, b)
	})
	processed.MostFrequentErrors = sortedFrequentErrors[:min(5, len(sortedFrequentErrors))]

	return &processed, nil
}

func decodeBody(body io.ReadCloser) ([]string, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	var logLines []string
	if err := json.Unmarshal(data, &logLines); err != nil {
		return nil, err
	}

	return logLines, nil
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Println("Failed to encode response:", err)
	}
}

func run() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	http.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		logLines, err := decodeBody(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		mu.Lock()
		id := len(jobs)

		jobCtx, jobCancel := context.WithCancel(ctx)
		job := &Job{
			ID:     fmt.Sprintf("job-%d", id),
			Status: Queued,

			logLines: logLines,
			ctx:      jobCtx,
			cancel:   jobCancel,
		}

		jobs[job.ID] = job

		if err := enqueue(job); err != nil {
			job.cancel()
			delete(jobs, job.ID)
			mu.Unlock()

			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}

		mu.Unlock()

		writeJSON(w, http.StatusAccepted, map[string]string{"id": job.ID})
	})

	http.HandleFunc("GET /jobs", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		response := []Job{}

		for _, job := range jobs {
			response = append(response, *job)
		}
		mu.Unlock()

		writeJSON(w, http.StatusOK, response)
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

		writeJSON(w, http.StatusOK, jobSnapshot)
	})

	http.HandleFunc("DELETE /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		jobId := r.PathValue("id")
		if jobId == "" {
			http.Error(w, "Missing job ID", http.StatusBadRequest)
			return
		}

		mu.Lock()
		job := jobs[jobId]
		if job == nil {
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}

		switch job.Status {
		case Queued, Running:
			job.Status = Canceled
			job.cancel()
		}
		mu.Unlock()

		writeJSON(w, http.StatusOK, map[string]string{"id": job.ID})
	})

	for range 2 {
		go processQueue(ctx)
	}

	log.Println("Server starting at localhost:8080")
	return http.ListenAndServe(":8080", nil)
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
