package internal

import (
	"os/exec"
	"runtime"
	"strconv"
	"strings"
)

func detectPortsForPID(pid int) []int {
	if pid <= 0 {
		return nil
	}

	var ports []int

	switch runtime.GOOS {
	case "darwin", "linux":
		cmd := exec.Command("lsof", "-Pan", "-p", strconv.Itoa(pid), "-iTCP", "-sTCP:LISTEN")
		output, err := cmd.Output()
		if err != nil {
			return nil
		}

		lines := strings.Split(string(output), "\n")
		for _, line := range lines {
			if len(line) == 0 || strings.HasPrefix(line, "COMMAND") {
				continue
			}
			if !strings.Contains(line, "LISTEN") {
				continue
			}

			fields := strings.Fields(line)
			if len(fields) < 9 {
				continue
			}

			addr := fields[8]
			if strings.Contains(addr, ":") {
				var portStr string
				if strings.Contains(addr, "->") {
					parts := strings.Split(addr, "->")
					if len(parts) > 0 {
						localAddr := parts[0]
						portParts := strings.Split(localAddr, ":")
						if len(portParts) > 0 {
							portStr = portParts[len(portParts)-1]
						}
					}
				} else {
					parts := strings.Split(addr, ":")
					if len(parts) > 0 {
						portStr = parts[len(parts)-1]
					}
				}

				if portStr != "" {
					port, err := strconv.Atoi(strings.TrimSpace(portStr))
					if err == nil && port > 0 && port < 65536 {
						ports = append(ports, port)
					}
				}
			}
		}
	case "windows":
		cmd := exec.Command("netstat", "-ano")
		output, err := cmd.Output()
		if err != nil {
			return nil
		}

		lines := strings.Split(string(output), "\n")
		pidStr := strconv.Itoa(pid)
		for _, line := range lines {
			if !strings.Contains(line, pidStr) || !strings.Contains(line, "LISTENING") {
				continue
			}

			fields := strings.Fields(line)
			if len(fields) >= 2 {
				addr := fields[1]
				if strings.Contains(addr, ":") {
					parts := strings.Split(addr, ":")
					if len(parts) > 0 {
						portStr := parts[len(parts)-1]
						port, err := strconv.Atoi(portStr)
						if err == nil && port > 0 && port < 65536 {
							ports = append(ports, port)
						}
					}
				}
			}
		}
	}

	return uniquePorts(ports)
}

func uniquePorts(ports []int) []int {
	seen := make(map[int]bool)
	var result []int
	for _, port := range ports {
		if !seen[port] {
			seen[port] = true
			result = append(result, port)
		}
	}
	return result
}

func getPrimaryPort(ports []int) int {
	if len(ports) == 0 {
		return 0
	}
	return ports[0]
}

func formatPorts(ports []int) string {
	if len(ports) == 0 {
		return ""
	}
	if len(ports) == 1 {
		return strconv.Itoa(ports[0])
	}
	var parts []string
	for _, p := range ports {
		parts = append(parts, strconv.Itoa(p))
	}
	return strings.Join(parts, ", ")
}
