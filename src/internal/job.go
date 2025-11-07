package internal

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

type ID string
type Status string

const (
	StatusBuilding Status = "building"
	StatusRunning  Status = "running"
	StatusStopped  Status = "stopped"
	StatusErrored  Status = "errored"
)

type Config struct {
	Name           string   // display name (e.g. dir name)
	Workdir        string   //project root
	Entry          string   // cmd (e.g. "./cmd/api")
	Env            []string // env vars
	Port           int      // optional, we can see what ports we are using
	ReloadEnabled  bool     // hot reload?
	AttachTerminal bool     // attach stdout/stderr directly to terminal
}

type EventType string

const (
	EventStarted   EventType = "started"
	EventStopped   EventType = "stopped"
	EventBuildOK   EventType = "build_ok"
	EventBuildFail EventType = "build_fail"
	EventCrashed   EventType = "crashed"
)

type Event struct {
	JobID     ID
	Type      EventType
	Msg       string
	Timestamp time.Time
}

type Job struct {
	ID     ID
	Config Config

	Status    Status
	PID       int
	LastErr   string
	Ports     []int
	StartedAt time.Time

	ReloadCh chan struct{}
	StopCh   chan struct{}

	Events chan Event
	Logs   chan []byte

	mu  sync.Mutex
	cmd *exec.Cmd
}

// creates job and wires channels but does not start it
func NewJob(id ID, cfg Config) *Job {
	if !cfg.ReloadEnabled {
		cfg.ReloadEnabled = true
	}
	return &Job{
		ID:       id,
		Config:   cfg,
		Status:   StatusStopped,
		ReloadCh: make(chan struct{}, 1),
		StopCh:   make(chan struct{}, 1),
		Events:   make(chan Event, 16),
		Logs:     make(chan []byte, 100),
	}
}

// goroutine which builds, runs, watches file, hot reloads
// listens on Reload and Stop channels and pushes events back to daemon
func (j *Job) Run(ctx context.Context) {
	defer close(j.Events)

	firstRun := true
	for {
		if !firstRun {
			j.logMessage("[gold] restarting application...\n")
		}
		firstRun = false

		j.setStatus(StatusBuilding, "")
		j.logMessage("[gold] building application...\n")
		j.emit(EventBuildOK, "building...")

		binaryPath, err := j.build(ctx)
		if err != nil {
			j.setStatus(StatusErrored, err.Error())
			j.logMessage(fmt.Sprintf("[gold] build failed: %v\n", err))
			j.emit(EventBuildFail, err.Error())

			if !j.waitForNextAction(ctx) {
				return
			}
			continue
		}

		j.logMessage("[gold] build successful, starting application...\n")

		if err := j.start(ctx, binaryPath); err != nil {
			j.setStatus(StatusErrored, err.Error())
			j.logMessage(fmt.Sprintf("[gold] failed to start: %v\n", err))
			j.emit(EventBuildFail, fmt.Sprintf("failed to start: %v", err))

			if !j.waitForNextAction(ctx) {
				return
			}
			continue
		}

		j.logMessage(fmt.Sprintf("[gold] application started (PID: %d)\n", j.PID))
		j.emit(EventStarted, "process started")

		if !j.monitorProcess(ctx) {
			return
		}

	}
}

// build binary into temp dir
// Handles: prebuilt executables (return as-is), single .go files, and packages (like go run)
func (j *Job) build(ctx context.Context) (binaryPath string, err error) {
	entryPath := j.Config.Entry
	if !filepath.IsAbs(entryPath) {
		entryPath = filepath.Join(j.Config.Workdir, entryPath)
	}

	var cmd *exec.Cmd
	entryInfo, err := os.Stat(entryPath)
	if err == nil && !entryInfo.IsDir() {
		if filepath.Ext(entryPath) == ".go" {
			binaryPath = filepath.Join(os.TempDir(), fmt.Sprintf("gold-%s", filepath.Base(entryPath)))
			if runtime.GOOS == "windows" {
				binaryPath += ".exe"
			}
			cmd = exec.CommandContext(ctx, "go", "build", "-o", binaryPath, entryPath)
			cmd.Dir = j.Config.Workdir
			cmd.Env = j.Config.Env
		} else {
			return entryPath, nil
		}
	} else {
		safeName := strings.ReplaceAll(j.Config.Entry, string(os.PathSeparator), "_")
		safeName = strings.ReplaceAll(safeName, " ", "_")
		safeName = strings.ReplaceAll(safeName, ".", "_")
		binaryPath = filepath.Join(os.TempDir(), fmt.Sprintf("gold-%s-%s", string(j.ID), safeName))
		if runtime.GOOS == "windows" {
			binaryPath += ".exe"
		}
		cmd = exec.CommandContext(ctx, "go", "build", "-o", binaryPath, j.Config.Entry)
		cmd.Dir = j.Config.Workdir
		cmd.Env = j.Config.Env
	}

	var stderr strings.Builder
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("build failed: %w: %s", err, stderr.String())
	}

	return binaryPath, nil
}

// start the child process
func (j *Job) start(ctx context.Context, binaryPath string) error {
	j.mu.Lock()
	needsStop := j.cmd != nil && j.cmd.Process != nil
	j.mu.Unlock()

	if needsStop {
		j.stop(ctx)
	}

	cmd := exec.CommandContext(ctx, binaryPath)
	cmd.Dir = j.Config.Workdir
	cmd.Env = j.Config.Env
	cmd.Stdin = os.Stdin

	if j.Config.AttachTerminal {
		if runtime.GOOS != "windows" {
			tty, err := os.OpenFile("/dev/tty", os.O_WRONLY, 0)
			if err == nil {
				cmd.Stdout = tty
				cmd.Stderr = tty
			} else {
				cmd.Stdout = os.Stdout
				cmd.Stderr = os.Stderr
			}
		} else {
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr
		}
	} else {
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			return fmt.Errorf("failed to create stdout pipe: %w", err)
		}
		stderr, err := cmd.StderrPipe()
		if err != nil {
			return fmt.Errorf("failed to create stderr pipe: %w", err)
		}

		go j.copyOutput(stdout, "[stdout]")
		go j.copyOutput(stderr, "[stderr]")
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("failed to start process: %w", err)
	}

	j.mu.Lock()
	j.cmd = cmd
	j.PID = cmd.Process.Pid
	j.StartedAt = time.Now()
	j.mu.Unlock()
	j.setStatus(StatusRunning, "")

	go func() {
		time.Sleep(500 * time.Millisecond)
		j.updatePorts()
	}()
	return nil
}

func (j *Job) copyOutput(r io.Reader, prefix string) {
	buf := make([]byte, 1024)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			line := append([]byte(prefix+" "), buf[:n]...)
			select {
			case j.Logs <- line:
			default:
			}
		}
		if err != nil {
			break
		}
	}
}

func (j *Job) logMessage(msg string) {
	select {
	case j.Logs <- []byte(msg):
	default:
	}
}

// stop the child process with SIGTerm + fallback
func (j *Job) stop(ctx context.Context) error {
	j.mu.Lock()
	cmd := j.cmd
	pid := j.PID
	j.mu.Unlock()

	if cmd == nil || cmd.Process == nil {
		return nil
	}

	j.logMessage(fmt.Sprintf("[gold] stopping application (PID: %d)...\n", pid))

	if runtime.GOOS != "windows" {
		_ = cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(done)
		}()
		select {
		case <-done:
			j.mu.Lock()
			j.cmd = nil
			j.PID = 0
			j.Ports = nil
			j.StartedAt = time.Time{}
			j.mu.Unlock()
			j.setStatus(StatusStopped, "")
			j.logMessage("[gold] application stopped\n")
			return nil
		case <-time.After(2 * time.Second):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if err := cmd.Process.Kill(); err != nil {
		return fmt.Errorf("failed to kill process: %w", err)
	}

	j.mu.Lock()
	j.cmd = nil
	j.PID = 0
	j.Ports = nil
	j.StartedAt = time.Time{}
	j.mu.Unlock()
	j.setStatus(StatusStopped, "")
	j.logMessage("[gold] application forcefully killed\n")
	return nil
}

func (j *Job) setStatus(s Status, msg string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.Status = s
	if msg != "" {
		j.LastErr = msg
	}
}

func (j *Job) emit(e EventType, msg string) {
	select {
	case j.Events <- Event{
		JobID:     j.ID,
		Type:      e,
		Msg:       msg,
		Timestamp: time.Now(),
	}:
	default:
	}
}

func (j *Job) waitForNextAction(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	case <-j.StopCh:
		return false
	case <-j.ReloadCh:
		return true
	}
}

func (j *Job) monitorProcess(ctx context.Context) bool {
	changeCh := make(chan struct{}, 1)

	if j.Config.ReloadEnabled {
		go func() {
			if err := WatchAndNotify(ctx, j.Config.Workdir, changeCh); err != nil {
				j.emit(EventCrashed, fmt.Sprintf("watcher error: %v", err))
			}
		}()
	}

	portUpdateTicker := time.NewTicker(2 * time.Second)
	defer portUpdateTicker.Stop()

	done := make(chan error, 1)
	go func() {
		j.mu.Lock()
		cmd := j.cmd
		j.mu.Unlock()
		if cmd != nil {
			done <- cmd.Wait()
		}
	}()

	for {
		select {
		case <-ctx.Done():
			j.stop(ctx)
			return false
		case <-j.StopCh:
			j.stop(ctx)
			return false
		case <-j.ReloadCh:
			if j.Config.ReloadEnabled {
				j.logMessage("[gold] reload triggered\n")
				j.stop(ctx)
				return true
			} else {
				j.logMessage("[gold] reload requested but hot reload is disabled\n")
			}
		case <-changeCh:
			if j.Config.ReloadEnabled {
				j.logMessage("[gold] file change detected, reloading...\n")
				time.Sleep(150 * time.Millisecond)
				drain(changeCh)
				j.stop(ctx)
				return true
			}
		case <-portUpdateTicker.C:
			if j.Status == StatusRunning {
				j.updatePorts()
			}
		case err := <-done:
			if err != nil {
				j.setStatus(StatusErrored, err.Error())
				j.logMessage(fmt.Sprintf("[gold] application crashed: %v\n", err))
				j.emit(EventCrashed, fmt.Sprintf("process exited with error: %v", err))
			} else {
				j.setStatus(StatusStopped, "")
				j.logMessage("[gold] application exited normally\n")
				j.emit(EventStopped, "process exited normally")
			}
			j.mu.Lock()
			j.cmd = nil
			j.PID = 0
			j.Ports = nil
			j.StartedAt = time.Time{}
			j.mu.Unlock()
			return j.waitForNextAction(ctx)
		}
	}
}

func drain(ch <-chan struct{}) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

func (j *Job) updatePorts() {
	j.mu.Lock()
	pid := j.PID
	j.mu.Unlock()

	if pid > 0 {
		ports := detectPortsForPID(pid)
		j.mu.Lock()
		j.Ports = ports
		j.mu.Unlock()
	}
}

func (j *Job) GetPorts() []int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.Ports
}

func (j *Job) GetUptime() time.Duration {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.StartedAt.IsZero() {
		return 0
	}
	return time.Since(j.StartedAt)
}
