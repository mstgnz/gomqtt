package metrics

import (
	"context"
	"runtime"
	"time"
)

// CollectSystemMetrics updates the memory gauge until ctx ends. The CPU time of the process is
// in process_cpu_seconds_total, which the Prometheus client exports itself.
func CollectSystemMetrics(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		SystemMemoryUsage.Set(float64(stats.Alloc))
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
