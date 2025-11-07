package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/jackbarry24/gold/internal"
)

const (
	defaultHost = "127.0.0.1"
	defaultPort = 6060
)

func printUsage() {
	fmt.Fprintf(os.Stdout, "Gold - Process Manager & Hot Reload\n\n")
	fmt.Fprintf(os.Stdout, "USAGE:\n")
	fmt.Fprintf(os.Stdout, "  gold [COMMAND] [ARGUMENTS]\n\n")
	fmt.Fprintf(os.Stdout, "COMMANDS:\n")
	fmt.Fprintf(os.Stdout, "  <entry>              Start a new job for the given entry point\n")
	fmt.Fprintf(os.Stdout, "                       (e.g., gold main.go or gold ./cmd/app)\n\n")
	fmt.Fprintf(os.Stdout, "  daemon               Start the gold daemon in the background\n")
	fmt.Fprintf(os.Stdout, "  stop, kill           Stop the gold daemon\n\n")
	fmt.Fprintf(os.Stdout, "  list, ls             List all running jobs with details\n")
	fmt.Fprintf(os.Stdout, "                       (ID, name, status, PID, ports, uptime, reload status)\n\n")
	fmt.Fprintf(os.Stdout, "  reload <id>          Manually reload a job\n")
	fmt.Fprintf(os.Stdout, "  toggle <id>          Toggle hot reload on/off for a job\n")
	fmt.Fprintf(os.Stdout, "  stop-job <id>        Stop a running job\n")
	fmt.Fprintf(os.Stdout, "  remove <id>          Remove a job from the dashboard\n\n")
	fmt.Fprintf(os.Stdout, "OPTIONS:\n")
	fmt.Fprintf(os.Stdout, "  -h, --help           Show this help message\n\n")
	fmt.Fprintf(os.Stdout, "EXAMPLES:\n")
	fmt.Fprintf(os.Stdout, "  gold main.go                    Start a job for main.go\n")
	fmt.Fprintf(os.Stdout, "  gold daemon                     Start the daemon\n")
	fmt.Fprintf(os.Stdout, "  gold list                       List all jobs\n")
	fmt.Fprintf(os.Stdout, "  gold reload 1                   Reload job with ID 1\n")
	fmt.Fprintf(os.Stdout, "  gold toggle 1                   Toggle reload for job 1\n")
	fmt.Fprintf(os.Stdout, "  gold stop-job 1                 Stop job 1\n")
	fmt.Fprintf(os.Stdout, "  gold stop                        Stop the daemon\n\n")
	fmt.Fprintf(os.Stdout, "DASHBOARD:\n")
	fmt.Fprintf(os.Stdout, "  Access the web dashboard at http://127.0.0.1:6060\n")
}

func main() {
	log.SetFlags(0)

	if len(os.Args) > 1 {
		arg := os.Args[1]

		if arg == "-h" || arg == "--help" {
			printUsage()
			os.Exit(0)
		}

		switch arg {
		case "daemon":
			if err := startDaemon(); err != nil {
				log.Fatal(err)
			}
			return
		case "daemon-run":
			runDaemon()
			return
		case "stop", "kill":
			if err := stopDaemon(); err != nil {
				log.Fatal(err)
			}
			return
		case "list", "ls":
			if err := listJobs(); err != nil {
				log.Fatal(err)
			}
			return
		case "reload":
			if len(os.Args) < 3 {
				log.Fatal("usage: gold reload <job-id>")
			}
			if err := reloadJob(os.Args[2]); err != nil {
				log.Fatal(err)
			}
			return
		case "toggle":
			if len(os.Args) < 3 {
				log.Fatal("usage: gold toggle <job-id>")
			}
			if err := toggleJob(os.Args[2]); err != nil {
				log.Fatal(err)
			}
			return
		case "stop-job":
			if len(os.Args) < 3 {
				log.Fatal("usage: gold stop-job <job-id>")
			}
			if err := stopJob(os.Args[2]); err != nil {
				log.Fatal(err)
			}
			return
		case "remove":
			if len(os.Args) < 3 {
				log.Fatal("usage: gold remove <job-id>")
			}
			if err := removeJob(os.Args[2]); err != nil {
				log.Fatal(err)
			}
			return
		default:
			entry := arg
			if err := runClient(entry); err != nil {
				log.Fatal(err)
			}
			return
		}
	}

	printUsage()
	os.Exit(1)
}

func startDaemon() error {
	addr := fmt.Sprintf("%s:%d", defaultHost, defaultPort)

	if daemonAlive(addr) {
		fmt.Println("[gold] daemon is already running")
		return nil
	}

	cmd := exec.Command(os.Args[0], "daemon-run")
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if runtime.GOOS != "windows" {
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Setsid: true,
		}
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("failed to start daemon: %w", err)
	}

	go cmd.Wait()

	fmt.Printf("[gold] daemon starting on http://%s\n", addr)

	for range 30 {
		time.Sleep(100 * time.Millisecond)
		if daemonAlive(addr) {
			fmt.Println("[gold] daemon started")
			return nil
		}
	}

	return fmt.Errorf("daemon did not become ready")
}

func runDaemon() {
	if runtime.GOOS != "windows" {
		signal.Ignore(os.Interrupt, syscall.SIGTERM)
	}

	ctx := context.Background()

	d := &internal.Daemon{
		Host: defaultHost,
		Port: defaultPort,
	}

	log.Printf("[gold] daemon starting on http://%s:%d\n", d.Host, d.Port)

	if err := d.Run(ctx); err != nil && err != http.ErrServerClosed {
		log.Fatalf("[gold] daemon error: %v\n", err)
	}
}

func runClient(entry string) error {
	addr := fmt.Sprintf("%s:%d", defaultHost, defaultPort)

	if err := ensureDaemon(addr); err != nil {
		return fmt.Errorf("failed to start daemon: %w", err)
	}

	cwd, err := os.Getwd()
	if err != nil {
		return err
	}

	fmt.Printf("[gold] dashboard: http://%s\n", addr)
	fmt.Printf("[gold] press Ctrl+C to stop\n\n")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigCh
		fmt.Fprintf(os.Stderr, "\n[gold] stopping...\n")
		cancel()
	}()

	return runApplication(ctx, cwd, entry)
}

func runApplication(ctx context.Context, workdir, entry string) error {
	var cmd *exec.Cmd
	var binaryPath string

	buildAndRun := func() error {
		if cmd != nil && cmd.Process != nil {
			if runtime.GOOS != "windows" {
				cmd.Process.Signal(os.Interrupt)
				time.Sleep(200 * time.Millisecond)
			}
			cmd.Process.Kill()
			cmd.Wait()
		}

		entryPath := entry
		if !filepath.IsAbs(entryPath) {
			entryPath = filepath.Join(workdir, entryPath)
		}

		entryInfo, err := os.Stat(entryPath)
		if err == nil && !entryInfo.IsDir() {
			if filepath.Ext(entryPath) == ".go" {
				binaryPath = filepath.Join(os.TempDir(), fmt.Sprintf("gold-%s", filepath.Base(entryPath)))
				if runtime.GOOS == "windows" {
					binaryPath += ".exe"
				}
				buildCmd := exec.CommandContext(ctx, "go", "build", "-o", binaryPath, entryPath)
				buildCmd.Dir = workdir
				buildCmd.Env = os.Environ()
				buildCmd.Stderr = os.Stderr
				if err := buildCmd.Run(); err != nil {
					return fmt.Errorf("build failed: %w", err)
				}
			} else {
				binaryPath = entryPath
			}
		} else {
			safeName := strings.ReplaceAll(entry, string(os.PathSeparator), "_")
			safeName = strings.ReplaceAll(safeName, " ", "_")
			safeName = strings.ReplaceAll(safeName, ".", "_")
			binaryPath = filepath.Join(os.TempDir(), fmt.Sprintf("gold-%s", safeName))
			if runtime.GOOS == "windows" {
				binaryPath += ".exe"
			}
			buildCmd := exec.CommandContext(ctx, "go", "build", "-o", binaryPath, entry)
			buildCmd.Dir = workdir
			buildCmd.Env = os.Environ()
			buildCmd.Stderr = os.Stderr
			if err := buildCmd.Run(); err != nil {
				return fmt.Errorf("build failed: %w", err)
			}
		}

		cmd = exec.CommandContext(ctx, binaryPath)
		cmd.Dir = workdir
		cmd.Env = os.Environ()
		cmd.Stdin = os.Stdin
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr

		return cmd.Start()
	}

	if err := buildAndRun(); err != nil {
		return err
	}

	changeCh := make(chan struct{}, 1)
	go func() {
		if err := internal.WatchAndNotify(ctx, workdir, changeCh); err != nil && err != context.Canceled {
			fmt.Fprintf(os.Stderr, "[gold] watcher error: %v\n", err)
		}
	}()

	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	for {
		select {
		case <-ctx.Done():
			if cmd != nil && cmd.Process != nil {
				if runtime.GOOS != "windows" {
					cmd.Process.Signal(os.Interrupt)
					time.Sleep(200 * time.Millisecond)
				}
				cmd.Process.Kill()
			}
			return nil
		case <-changeCh:
			fmt.Fprintf(os.Stderr, "[gold] file change detected, reloading...\n")
			time.Sleep(150 * time.Millisecond)
			for {
				select {
				case <-changeCh:
				default:
					goto rebuild
				}
			}
		rebuild:
			if cmd != nil && cmd.Process != nil {
				if runtime.GOOS != "windows" {
					cmd.Process.Signal(os.Interrupt)
					time.Sleep(200 * time.Millisecond)
				}
				cmd.Process.Kill()
				cmd.Wait()
			}
			if err := buildAndRun(); err != nil {
				fmt.Fprintf(os.Stderr, "[gold] rebuild failed: %v\n", err)
				continue
			}
			done = make(chan error, 1)
			go func() {
				done <- cmd.Wait()
			}()
		case err := <-done:
			if err != nil {
				fmt.Fprintf(os.Stderr, "[gold] application exited with error: %v\n", err)
			}
			if ctx.Err() != nil {
				return nil
			}
			fmt.Fprintf(os.Stderr, "[gold] application exited, waiting for changes...\n")
			select {
			case <-ctx.Done():
				return nil
			case <-changeCh:
				fmt.Fprintf(os.Stderr, "[gold] file change detected, rebuilding...\n")
				time.Sleep(150 * time.Millisecond)
				for {
					select {
					case <-changeCh:
					default:
						goto rebuild2
					}
				}
			rebuild2:
				if err := buildAndRun(); err != nil {
					fmt.Fprintf(os.Stderr, "[gold] rebuild failed: %v\n", err)
					continue
				}
				done = make(chan error, 1)
				go func() {
					done <- cmd.Wait()
				}()
			}
		}
	}
}

func ensureDaemon(addr string) error {
	if daemonAlive(addr) {
		return nil
	}

	cmd := exec.Command(os.Args[0], "daemon")
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if runtime.GOOS != "windows" {
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Setsid: true,
		}
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("starting daemon: %w", err)
	}

	go cmd.Wait()

	for range 30 {
		time.Sleep(100 * time.Millisecond)
		if daemonAlive(addr) {
			return nil
		}
	}

	return fmt.Errorf("daemon did not become ready at %s", addr)
}

func daemonAlive(addr string) bool {
	url := fmt.Sprintf("http://%s/healthz", addr)
	client := &http.Client{
		Timeout: 200 * time.Millisecond,
	}
	resp, err := client.Get(url)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func stopDaemon() error {
	addr := fmt.Sprintf("%s:%d", defaultHost, defaultPort)

	if !daemonAlive(addr) {
		fmt.Println("[gold] daemon is not running")
		return nil
	}

	url := fmt.Sprintf("http://%s/api/shutdown", addr)
	client := &http.Client{
		Timeout: 2 * time.Second,
	}
	resp, err := client.Post(url, "application/json", nil)
	if err != nil {
		return fmt.Errorf("failed to stop daemon: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		fmt.Println("[gold] daemon stopped")
		return nil
	}

	return fmt.Errorf("daemon returned status: %s", resp.Status)
}

type jobInfo struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Status        string `json:"status"`
	PID           int    `json:"pid"`
	Port          int    `json:"port"`
	Ports         []int  `json:"ports"`
	LastErr       string `json:"last_err"`
	IsDaemon      bool   `json:"is_daemon"`
	CanReload     bool   `json:"can_reload"`
	ReloadEnabled bool   `json:"reload_enabled"`
	Uptime        int64  `json:"uptime"`
}

func listJobs() error {
	addr := fmt.Sprintf("%s:%d", defaultHost, defaultPort)
	if !daemonAlive(addr) {
		return fmt.Errorf("daemon is not running")
	}

	url := fmt.Sprintf("http://%s/api/jobs", addr)
	resp, err := http.Get(url)
	if err != nil {
		return fmt.Errorf("failed to get jobs: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("daemon returned %s: %s", resp.Status, string(body))
	}

	var jobs []jobInfo
	if err := json.NewDecoder(resp.Body).Decode(&jobs); err != nil {
		return fmt.Errorf("failed to decode response: %w", err)
	}

	if len(jobs) == 0 {
		return nil
	}

	fmt.Printf("%-8s %-20s %-10s %6s %-15s %-10s %s\n", "ID", "NAME", "STATUS", "PID", "PORTS", "UPTIME", "RELOAD")

	for _, job := range jobs {
		portsStr := ""
		if len(job.Ports) > 0 {
			portStrs := make([]string, len(job.Ports))
			for i, p := range job.Ports {
				portStrs[i] = fmt.Sprintf("%d", p)
			}
			portsStr = strings.Join(portStrs, ",")
		} else if job.Port > 0 {
			portsStr = fmt.Sprintf("%d", job.Port)
		} else {
			portsStr = "-"
		}

		uptimeStr := formatUptime(job.Uptime)
		if uptimeStr == "" {
			uptimeStr = "-"
		}

		reloadStr := "-"
		if !job.IsDaemon {
			if job.ReloadEnabled {
				reloadStr = "enabled"
			} else {
				reloadStr = "disabled"
			}
		}

		name := job.Name
		if len(name) > 20 {
			name = name[:17] + "..."
		}

		fmt.Printf("%-8s %-20s %-10s %6d %-15s %-10s %s\n",
			job.ID,
			name,
			job.Status,
			job.PID,
			portsStr,
			uptimeStr,
			reloadStr,
		)
	}

	return nil
}

func formatUptime(ms int64) string {
	if ms < 1000 {
		return "0s"
	}
	seconds := ms / 1000
	minutes := seconds / 60
	hours := minutes / 60
	days := hours / 24

	if days > 0 {
		return fmt.Sprintf("%dd%dh", days, hours%24)
	} else if hours > 0 {
		return fmt.Sprintf("%dh%dm", hours, minutes%60)
	} else if minutes > 0 {
		return fmt.Sprintf("%dm%ds", minutes, seconds%60)
	} else {
		return fmt.Sprintf("%ds", seconds)
	}
}

func reloadJob(jobID string) error {
	addr := fmt.Sprintf("%s:%d", defaultHost, defaultPort)
	if !daemonAlive(addr) {
		return fmt.Errorf("daemon is not running")
	}

	url := fmt.Sprintf("http://%s/api/jobs/reload?id=%s", addr, jobID)
	resp, err := http.Post(url, "application/json", nil)
	if err != nil {
		return fmt.Errorf("failed to reload job: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("job not found: %s", string(body))
	}

	if resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("failed to reload job: %s: %s", resp.Status, string(body))
	}

	fmt.Printf("Job %s reloaded\n", jobID)
	return nil
}

func toggleJob(jobID string) error {
	addr := fmt.Sprintf("%s:%d", defaultHost, defaultPort)
	if !daemonAlive(addr) {
		return fmt.Errorf("daemon is not running")
	}

	url := fmt.Sprintf("http://%s/api/jobs/toggle?id=%s", addr, jobID)
	resp, err := http.Post(url, "application/json", nil)
	if err != nil {
		return fmt.Errorf("failed to toggle job: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("job not found: %s", string(body))
	}

	if resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("failed to toggle job: %s: %s", resp.Status, string(body))
	}

	fmt.Printf("Job %s reload toggled\n", jobID)
	return nil
}

func stopJob(jobID string) error {
	addr := fmt.Sprintf("%s:%d", defaultHost, defaultPort)
	if !daemonAlive(addr) {
		return fmt.Errorf("daemon is not running")
	}

	url := fmt.Sprintf("http://%s/api/jobs/stop?id=%s", addr, jobID)
	resp, err := http.Post(url, "application/json", nil)
	if err != nil {
		return fmt.Errorf("failed to stop job: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("job not found: %s", string(body))
	}

	if resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("failed to stop job: %s: %s", resp.Status, string(body))
	}

	fmt.Printf("Job %s stopped\n", jobID)
	return nil
}

func removeJob(jobID string) error {
	addr := fmt.Sprintf("%s:%d", defaultHost, defaultPort)
	if !daemonAlive(addr) {
		return fmt.Errorf("daemon is not running")
	}

	url := fmt.Sprintf("http://%s/api/jobs/remove?id=%s", addr, jobID)
	resp, err := http.Post(url, "application/json", nil)
	if err != nil {
		return fmt.Errorf("failed to remove job: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("job not found: %s", string(body))
	}

	if resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("failed to remove job: %s: %s", resp.Status, string(body))
	}

	fmt.Printf("Job %s removed\n", jobID)
	return nil
}
