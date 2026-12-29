package workerloop

import (
	"context"
	"sync"
	"time"

	"chiperka-worker/internal/apiclient"
	"chiperka-worker/internal/hoststats"
)

const (
	sampleInterval = 5 * time.Second
	// maxSamples keeps ten minutes when the hub cannot be reached.
	maxSamples = 120
)

type timedSample struct {
	at time.Time
	apiclient.WorkerSample
}

// sampleBuffer collects measurements between heartbeats.
type sampleBuffer struct {
	mu      sync.Mutex
	samples []timedSample
}

func (b *sampleBuffer) add(at time.Time, s apiclient.WorkerSample) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.samples = append(b.samples, timedSample{at, s})
	if n := len(b.samples) - maxSamples; n > 0 {
		b.samples = append([]timedSample(nil), b.samples[n:]...)
	}
}

// pending returns the collected samples with their age: the clocks of the worker
// and the hub may differ.
func (b *sampleBuffer) pending(now time.Time) []apiclient.WorkerSample {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]apiclient.WorkerSample, 0, len(b.samples))
	for _, s := range b.samples {
		s.AgeMs = now.Sub(s.at).Milliseconds()
		out = append(out, s.WorkerSample)
	}
	return out
}

// sent drops the samples taken up to the time of a delivered heartbeat.
func (b *sampleBuffer) sent(until time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	i := 0
	for i < len(b.samples) && !b.samples[i].at.After(until) {
		i++
	}
	b.samples = b.samples[i:]
}

// collectSamples measures the machine and the taken slots until ctx ends.
func collectSamples(ctx context.Context, state *State, b *sampleBuffer) {
	host := hoststats.New()
	tick := time.NewTicker(sampleInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-tick.C:
			b.add(now, apiclient.WorkerSample{Jobs: state.Count(), Weight: state.UsedWeight(), Host: host.Sample(now)})
		}
	}
}
