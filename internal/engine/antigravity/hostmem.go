package antigravity

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	memMiB uint64 = 1024 * 1024
	memGiB uint64 = 1024 * memMiB
)

// effectiveAgyMemoryLimitBytes 返回当前运行环境可用于控制 agy 并发进程预算的物理/cgroup 内存上限（未知时返回 0）。
func effectiveAgyMemoryLimitBytes() uint64 {
	var best uint64
	if total := readProcMemTotalBytes(); total > 0 {
		best = total
	}
	if cgMax := readCgroupMemoryMaxBytes(); cgMax > 0 && (best == 0 || cgMax < best) {
		best = cgMax
	}
	return best
}

func readProcMemTotalBytes() uint64 {
	raw, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(strings.TrimPrefix(line, "MemTotal:"))
		if len(fields) == 0 {
			return 0
		}
		kb, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil || kb == 0 {
			return 0
		}
		return kb * 1024
	}
	return 0
}

func readCgroupMemoryMaxBytes() uint64 {
	candidates := []string{"/sys/fs/cgroup/memory.max"}
	if rawCG, err := os.ReadFile("/proc/self/cgroup"); err == nil {
		for _, line := range strings.Split(strings.TrimSpace(string(rawCG)), "\n") {
			parts := strings.SplitN(line, ":", 3)
			if len(parts) != 3 {
				continue
			}
			rel := strings.TrimSpace(parts[2])
			if rel == "" || rel == "/" {
				continue
			}
			candidates = append([]string{filepath.Join("/sys/fs/cgroup", strings.TrimPrefix(rel, "/"), "memory.max")}, candidates...)
		}
	}
	for _, p := range candidates {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		val := strings.TrimSpace(string(raw))
		if val == "" || val == "max" {
			continue
		}
		if n, err := strconv.ParseUint(val, 10, 64); err == nil && n > 0 {
			return n
		}
	}
	return 0
}

// defaultGlobalMaxLiveAgyProcs 按可用物理/cgroup 内存自适应全局活体 agy 子进程硬上限，
// 防止 2GB 小内存宿主机上多槽位 stream-json + acp + usage 并发膨胀触发 swap 抖动或内核卡死。
func defaultGlobalMaxLiveAgyProcs() int {
	limitBytes := effectiveAgyMemoryLimitBytes()
	switch {
	case limitBytes > 0 && limitBytes <= 3200*memMiB:
		return 3
	case limitBytes > 0 && limitBytes <= 6*memGiB:
		return 5
	default:
		return DefaultGlobalMaxLiveAgyProcs
	}
}

func defaultGlobalMaxWarmACPProcs() int {
	limitBytes := effectiveAgyMemoryLimitBytes()
	if limitBytes > 0 && limitBytes <= 3200*memMiB {
		return 1
	}
	return DefaultGlobalMaxWarmACPProcs
}
