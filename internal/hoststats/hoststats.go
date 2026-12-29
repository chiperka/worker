// Package hoststats measures how busy the worker's machine is. It reads /proc,
// which shows the whole machine even inside a container; elsewhere than on Linux
// the values stay zero.
package hoststats

import (
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Host is the load of the machine since the previous measurement.
type Host struct {
	CPUs        int     `json:"cpus"`
	CPUPct      float64 `json:"cpu_pct"` // of the whole machine
	IOWaitPct   float64 `json:"iowait_pct"`
	StealPct    float64 `json:"steal_pct"` // taken by other virtual machines
	Load1       float64 `json:"load1"`
	MemTotalMB  int64   `json:"mem_total_mb"`
	MemAvailMB  int64   `json:"mem_avail_mb"`
	SwapUsedMB  int64   `json:"swap_used_mb"`
	DiskUtilPct float64 `json:"disk_util_pct"` // busiest disk
	DiskReadMB  float64 `json:"disk_read_mb"`  // per second
	DiskWriteMB float64 `json:"disk_write_mb"` // per second
	DiskIOPS    float64 `json:"disk_iops"`
	DiskFreeMB  int64   `json:"disk_free_mb"`
	// Share of the last 10 s in which some task waited for the resource (PSI).
	WaitCPUPct float64 `json:"wait_cpu_pct"`
	WaitMemPct float64 `json:"wait_mem_pct"`
	WaitIOPct  float64 `json:"wait_io_pct"`
}

type cpuTimes struct{ total, idle, iowait, steal float64 }

type diskTimes struct{ ios, readSectors, writeSectors, busyMs float64 }

// Sampler keeps the previous counters; Sample is not safe for concurrent use.
type Sampler struct {
	proc  string
	at    time.Time
	cpu   cpuTimes
	disks map[string]diskTimes
}

func New() *Sampler { return newSampler("/proc") }

func newSampler(proc string) *Sampler {
	s := &Sampler{proc: proc}
	s.Sample(time.Now())
	return s
}

// Sample measures the time since the previous call.
func (s *Sampler) Sample(now time.Time) Host {
	var h Host
	cpu, cpus := s.readCPU()
	h.CPUs = cpus
	if d := cpu.total - s.cpu.total; s.cpu.total > 0 && d > 0 {
		h.IOWaitPct = pct(cpu.iowait-s.cpu.iowait, d)
		h.StealPct = pct(cpu.steal-s.cpu.steal, d)
		h.CPUPct = pct(d-(cpu.idle-s.cpu.idle)-(cpu.iowait-s.cpu.iowait)-(cpu.steal-s.cpu.steal), d)
	}
	disks := s.readDisks()
	if secs := now.Sub(s.at).Seconds(); !s.at.IsZero() && secs > 0 {
		for name, d := range disks {
			p, ok := s.disks[name]
			if !ok {
				continue
			}
			const sector = 512.0
			h.DiskReadMB += round(math.Max(0, d.readSectors-p.readSectors) * sector / 1e6 / secs)
			h.DiskWriteMB += round(math.Max(0, d.writeSectors-p.writeSectors) * sector / 1e6 / secs)
			h.DiskIOPS += round(math.Max(0, d.ios-p.ios) / secs)
			h.DiskUtilPct = math.Max(h.DiskUtilPct, pct(d.busyMs-p.busyMs, secs*1000))
		}
	}
	s.at, s.cpu, s.disks = now, cpu, disks

	mem := s.readMem()
	h.MemTotalMB, h.MemAvailMB = mem["MemTotal"]/1024, mem["MemAvailable"]/1024
	h.SwapUsedMB = (mem["SwapTotal"] - mem["SwapFree"]) / 1024
	if f := strings.Fields(s.read("loadavg")); len(f) > 0 {
		h.Load1 = num(f[0])
	}
	h.WaitCPUPct, h.WaitMemPct, h.WaitIOPct = s.pressure("cpu"), s.pressure("memory"), s.pressure("io")
	var st syscall.Statfs_t
	if h.CPUs > 0 && syscall.Statfs("/", &st) == nil { // the container's root lies on Docker's disk
		h.DiskFreeMB = int64(st.Bavail) * int64(st.Bsize) / (1 << 20)
	}
	return h
}

func (s *Sampler) read(name string) string {
	b, _ := os.ReadFile(filepath.Join(s.proc, name))
	return string(b)
}

func (s *Sampler) readCPU() (t cpuTimes, cpus int) {
	for _, line := range strings.Split(s.read("stat"), "\n") {
		f := strings.Fields(line)
		if len(f) < 9 || !strings.HasPrefix(f[0], "cpu") {
			continue
		}
		if f[0] != "cpu" {
			cpus++
			continue
		}
		// user nice system idle iowait irq softirq steal; guest time is part of user time
		for _, v := range f[1:9] {
			t.total += num(v)
		}
		t.idle, t.iowait, t.steal = num(f[4]), num(f[5]), num(f[8])
	}
	return t, cpus
}

// Whole disks only: partitions and LVM volumes would count the same traffic again.
var wholeDisk = regexp.MustCompile(`^(?:(?:sd|vd|xvd|hd)[a-z]+|nvme\d+n\d+|mmcblk\d+)$`)

func (s *Sampler) readDisks() map[string]diskTimes {
	out := map[string]diskTimes{}
	for _, line := range strings.Split(s.read("diskstats"), "\n") {
		f := strings.Fields(line)
		if len(f) < 13 || !wholeDisk.MatchString(f[2]) {
			continue
		}
		out[f[2]] = diskTimes{ios: num(f[3]) + num(f[7]), readSectors: num(f[5]), writeSectors: num(f[9]), busyMs: num(f[12])}
	}
	return out
}

func (s *Sampler) readMem() map[string]int64 {
	out := map[string]int64{}
	for _, line := range strings.Split(s.read("meminfo"), "\n") {
		if f := strings.Fields(line); len(f) >= 2 {
			out[strings.TrimSuffix(f[0], ":")] = int64(num(f[1]))
		}
	}
	return out
}

func (s *Sampler) pressure(resource string) float64 {
	for _, f := range strings.Fields(s.read(filepath.Join("pressure", resource))) {
		if v, ok := strings.CutPrefix(f, "avg10="); ok {
			return num(v) // the first line is "some"
		}
	}
	return 0
}

func num(s string) float64 {
	v, _ := strconv.ParseFloat(s, 64)
	return v
}

func round(v float64) float64 { return math.Round(v*10) / 10 }

func pct(part, whole float64) float64 { return round(math.Min(100, math.Max(0, part/whole*100))) }
