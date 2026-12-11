// Paging seen while a case runs: VM swap-ins from /proc/vmstat and Windows page-ins on the host.
// Both are reported next to the numbers, never used to drop a case.
package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/nnviet06/worker-pool-control-plane/experiments/probe/probelog"
)

// vmSwapIn returns the VM's pswpin counter, read through a worker container.
func vmSwapIn(ctx context.Context, container string) (int64, error) {
	out, err := exec.CommandContext(ctx, "docker", "exec", container, "cat", "/proc/vmstat").Output()
	if err != nil {
		return 0, err
	}
	for line := range strings.SplitSeq(string(out), "\n") {
		if v, ok := strings.CutPrefix(line, "pswpin "); ok {
			return strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		}
	}
	return 0, fmt.Errorf("pswpin not in /proc/vmstat")
}

// One process for the whole run, so sampling does not start a new process every second.
const hostScript = `while ($true) { $p = Get-CimInstance Win32_PerfFormattedData_PerfOS_Memory; ` +
	`"{0} {1}" -f $p.PagesInputPersec, $p.AvailableMBytes; Start-Sleep -Seconds 1 }`

// hostSampler keeps Windows page-in and available-memory samples taken once a second.
type hostSampler struct {
	mu      sync.Mutex
	pagesIn []float64
	availMB []float64

	cancel context.CancelFunc
	done   chan struct{} // closed once the sampling process has exited
}

// start samples until stop is called or ctx ends; if the process cannot start the sampler stays
// empty.
func (h *hostSampler) start(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(ctx, "powershell", "-NoProfile", "-Command", hostScript)
	out, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		return err
	}
	if err := cmd.Start(); err != nil {
		cancel()
		return err
	}
	h.cancel, h.done = cancel, make(chan struct{})
	go func() {
		defer close(h.done)
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			f := strings.Fields(sc.Text())
			if len(f) != 2 {
				continue
			}
			p, err1 := strconv.ParseFloat(f[0], 64)
			a, err2 := strconv.ParseFloat(f[1], 64)
			if err1 != nil || err2 != nil {
				continue
			}
			h.mu.Lock()
			h.pagesIn = append(h.pagesIn, p)
			h.availMB = append(h.availMB, a)
			h.mu.Unlock()
		}
		if err := sc.Err(); err != nil && ctx.Err() == nil {
			fmt.Fprintln(os.Stderr, "host paging stopped:", err)
		}
		_ = cmd.Wait()
	}()
	return nil
}

// stop ends the sampling process and waits for it to exit. Without the wait, the process
// outlives a runner that returns from main and keeps querying WMI every second.
func (h *hostSampler) stop() {
	if h.cancel == nil {
		return
	}
	h.cancel()
	<-h.done
}

// reset drops the samples taken so far.
func (h *hostSampler) reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pagesIn, h.availMB = nil, nil
}

// snapshot fills the host fields of c from the samples since the last reset.
func (h *hostSampler) snapshot(c *probelog.Case) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c.HostSamples = len(h.pagesIn)
	if c.HostSamples == 0 {
		return
	}
	var sum float64
	for _, p := range h.pagesIn {
		sum += p
	}
	c.HostPagesInMean = sum / float64(c.HostSamples)
	c.HostPagesInMax = slices.Max(h.pagesIn)
	c.HostAvailMinMB = slices.Min(h.availMB)
}
