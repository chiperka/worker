package workerloop

import (
	"testing"
	"time"

	"chiperka-worker/internal/apiclient"
)

func TestSampleBuffer(t *testing.T) {
	var b sampleBuffer
	t0 := time.Now()
	for i := 0; i < maxSamples+3; i++ {
		b.add(t0.Add(time.Duration(i)*time.Second), apiclient.WorkerSample{Jobs: i})
	}
	now := t0.Add((maxSamples + 2) * time.Second)
	got := b.pending(now)
	if len(got) != maxSamples || got[0].Jobs != 3 || got[len(got)-1].AgeMs != 0 || got[len(got)-2].AgeMs != 1000 {
		t.Fatalf("the oldest samples must go first: %d samples, first %+v, last %+v", len(got), got[0], got[len(got)-1])
	}
	// A sample taken while the heartbeat was on its way waits for the next one.
	b.add(now.Add(time.Second), apiclient.WorkerSample{Jobs: 999})
	b.sent(now)
	if got = b.pending(now.Add(time.Second)); len(got) != 1 || got[0].Jobs != 999 {
		t.Fatalf("after delivery: %+v", got)
	}
}
