package hoststats

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func write(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSample(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, map[string]string{
		"stat":            "cpu  100 0 100 700 50 0 0 50 0 0\ncpu0 50 0 50 350 25 0 0 25 0 0\ncpu1 50 0 50 350 25 0 0 25 0 0\n",
		"diskstats":       "259 0 nvme0n1 100 0 1000 0 100 0 1000 0 0 1000 0\n259 1 nvme0n1p1 100 0 1000 0 100 0 1000 0 0 1000 0\n",
		"meminfo":         "MemTotal: 2048000 kB\nMemAvailable: 1024000 kB\nSwapTotal: 2048 kB\nSwapFree: 1024 kB\n",
		"loadavg":         "3.50 1 1 1/1 1\n",
		"pressure/io":     "some avg10=12.50 avg60=0 avg300=0 total=1\nfull avg10=9.00 avg60=0 avg300=0 total=1\n",
		"pressure/cpu":    "some avg10=1.00 avg60=0 avg300=0 total=1\n",
		"pressure/memory": "some avg10=0.00 avg60=0 avg300=0 total=1\n",
	})
	s := newSampler(dir)
	start := s.at
	// 1000 more ticks: 400 busy, 400 idle, 100 iowait, 100 steal. The disk is busy half of the 10 s.
	write(t, dir, map[string]string{
		"stat":      "cpu  300 0 300 1100 150 0 0 150 0 0\ncpu0 1 0 1 1 1 0 0 1 0 0\ncpu1 1 0 1 1 1 0 0 1 0 0\n",
		"diskstats": "259 0 nvme0n1 600 0 21000 0 600 0 41000 0 0 6000 0\n259 1 nvme0n1p1 600 0 21000 0 600 0 41000 0 0 6000 0\n",
	})
	h := s.Sample(start.Add(10 * time.Second))
	if h.CPUs != 2 || h.CPUPct != 40 || h.IOWaitPct != 10 || h.StealPct != 10 || h.Load1 != 3.5 {
		t.Errorf("cpu: %+v", h)
	}
	if h.DiskIOPS != 100 || h.DiskReadMB != 1 || h.DiskWriteMB != 2 || h.DiskUtilPct != 50 {
		t.Errorf("disk (partitions must not count twice): %+v", h)
	}
	if h.MemTotalMB != 2000 || h.MemAvailMB != 1000 || h.SwapUsedMB != 1 {
		t.Errorf("memory: %+v", h)
	}
	if h.WaitIOPct != 12.5 || h.WaitCPUPct != 1 {
		t.Errorf("pressure: %+v", h)
	}
}

func TestSampleWithoutProc(t *testing.T) {
	if h := newSampler(filepath.Join(t.TempDir(), "none")).Sample(time.Now()); h != (Host{}) {
		t.Errorf("want zero values, got %+v", h)
	}
}
