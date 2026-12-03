package apiclient

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// ProgressUpdate is one step transition of a job.
type ProgressUpdate struct {
	Step       string `json:"step"`
	Status     string `json:"status"`
	DurationMs int64  `json:"duration_ms"`
	Error      string `json:"error,omitempty"`
}

// ProgressReporter sends step progress of one job in the background, so a step
// never waits for the hub. Updates that pile up while a request is in flight go
// out together in the next one. Progress stays best-effort, as before.
//
// Lifecycle: NewProgressReporter() → Report() → Close() before CompleteJob.
type ProgressReporter struct {
	c        *Client
	ctx      context.Context
	jobID    string
	token    string
	workerID string

	mu      sync.Mutex
	pending []ProgressUpdate
	closed  bool
	kick    chan struct{}
	done    chan struct{}

	single bool // the hub has no batch endpoint: send one update per request
}

// NewProgressReporter starts the background sender for one job.
func (c *Client) NewProgressReporter(ctx context.Context, jobID, token, workerID string) *ProgressReporter {
	r := &ProgressReporter{
		c: c, ctx: ctx, jobID: jobID, token: token, workerID: workerID,
		kick: make(chan struct{}, 1),
		done: make(chan struct{}),
	}
	go r.run()
	return r
}

// Report queues a step transition. Never blocks on the network.
func (r *ProgressReporter) Report(step, status string, durationMs int64, errMsg string) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.pending = append(r.pending, ProgressUpdate{Step: step, Status: status, DurationMs: durationMs, Error: errMsg})
	r.mu.Unlock()
	r.wake()
}

// Close sends what is still queued and stops the sender. It waits at most
// timeout, so a slow hub delays the job result only that long.
func (r *ProgressReporter) Close(timeout time.Duration) {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	r.wake()
	select {
	case <-r.done:
	case <-time.After(timeout):
		r.c.logger.Warn("progress reports still pending at job end", "job_id", r.jobID)
	}
}

func (r *ProgressReporter) wake() {
	select {
	case r.kick <- struct{}{}:
	default:
	}
}

func (r *ProgressReporter) run() {
	defer close(r.done)
	for {
		select {
		case <-r.kick:
		case <-r.ctx.Done():
			return
		}
		for {
			r.mu.Lock()
			batch, closed := r.pending, r.closed
			r.pending = nil
			r.mu.Unlock()
			if len(batch) == 0 {
				if closed {
					return
				}
				break
			}
			r.send(batch)
		}
	}
}

func (r *ProgressReporter) send(batch []ProgressUpdate) {
	if !r.single {
		body := map[string]interface{}{"worker_id": r.workerID, "steps": batch}
		err := r.c.doRequest(r.ctx, "POST", fmt.Sprintf("/api/jobs/%s/progress/batch", r.jobID), body, nil, r.token)
		if err == nil {
			return
		}
		var ae *APIError
		if !errors.As(err, &ae) || (ae.StatusCode != http.StatusNotFound && ae.StatusCode != http.StatusMethodNotAllowed) {
			r.c.logger.Warn("progress report failed", "job_id", r.jobID, "steps", len(batch), "error", err)
			return
		}
		r.single = true // an older hub
	}
	for _, u := range batch {
		r.c.ReportProgress(r.ctx, r.jobID, r.token, r.workerID, u.Step, u.Status, u.DurationMs, u.Error)
	}
}
