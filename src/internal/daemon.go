package internal

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

//go:embed static
var staticFiles embed.FS

type Daemon struct {
	mu   sync.Mutex
	jobs map[ID]*Job

	Host string
	Port int

	startedAt    time.Time
	shutdownCh   chan struct{}
	shutdownOnce sync.Once
}

type JobSummary struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Status        Status `json:"status"`
	PID           int    `json:"pid"`
	Port          int    `json:"port"`
	Ports         []int  `json:"ports"`
	LastErr       string `json:"last_err"`
	IsDaemon      bool   `json:"is_daemon"`
	CanReload     bool   `json:"can_reload"`
	ReloadEnabled bool   `json:"reload_enabled"`
	Uptime        int64  `json:"uptime"`
}

type StartJobRequest struct {
	Name           string   `json:"name"`
	Workdir        string   `json:"workdir"`
	Entry          string   `json:"entry"`
	Env            []string `json:"env"`
	Port           int      `json:"port"`
	AttachTerminal bool     `json:"attach_terminal"`
}

type StartJobResponse struct {
	ID string `json:"id"`
}

var jobCounter uint64

func newJobID() ID {
	n := atomic.AddUint64(&jobCounter, 1)
	return ID(strconv.FormatUint(n, 10))
}

func (d *Daemon) addr() string {
	host := d.Host
	if host == "" {
		host = "127.0.0.1"
	}
	port := d.Port
	if port == 0 {
		port = 6060
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}

func (d *Daemon) Run(ctx context.Context) error {
	func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.jobs == nil {
			d.jobs = make(map[ID]*Job)
		}
		if d.shutdownCh == nil {
			d.shutdownCh = make(chan struct{})
		}
		d.startedAt = time.Now()
	}()

	go func() {
		<-d.shutdownCh
		d.gracefulShutdown()
	}()

	staticFS, err := fs.Sub(staticFiles, "static")
	if err != nil {
		return fmt.Errorf("failed to create static filesystem: %w", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", d.handleHealthz)
	mux.HandleFunc("/api/jobs", d.handleJobs)
	mux.HandleFunc("/api/jobs/reload", d.handleReloadJob)
	mux.HandleFunc("/api/jobs/stop", d.handleStopJob)
	mux.HandleFunc("/api/jobs/remove", d.handleRemoveJob)
	mux.HandleFunc("/api/jobs/toggle", d.handleToggleJob)
	mux.HandleFunc("/api/jobs/logs", d.handleJobLogs)
	mux.HandleFunc("/api/shutdown", d.handleShutdown)
	mux.Handle("/static/", http.StripPrefix("/static/", http.FileServer(http.FS(staticFS))))
	mux.HandleFunc("/", d.handleDashboard)

	addr := d.addr()
	srv := &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		return ctx.Err()
	case <-d.shutdownCh:
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		return nil
	case err := <-errCh:
		return err
	}
}

func normalizeEntry(workdir, entry string) string {
	entryPath := entry
	if !filepath.IsAbs(entryPath) {
		entryPath = filepath.Join(workdir, entryPath)
	}

	info, err := os.Stat(entryPath)
	if err != nil {
		return entry
	}

	if info.IsDir() {
		mainGo := filepath.Join(entryPath, "main.go")
		if _, err := os.Stat(mainGo); err == nil {
			rel, err := filepath.Rel(workdir, mainGo)
			if err == nil {
				return rel
			}
		}
	}

	rel, err := filepath.Rel(workdir, entryPath)
	if err != nil {
		return entry
	}
	return rel
}

func jobKey(workdir, entry string) string {
	normalized := normalizeEntry(workdir, entry)
	key := filepath.Join(workdir, normalized)
	absKey, _ := filepath.Abs(key)
	hash := sha256.Sum256([]byte(absKey))
	return hex.EncodeToString(hash[:])[:16]
}

func (d *Daemon) AddJob(ctx context.Context, cfg Config) (ID, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.jobs == nil {
		d.jobs = make(map[ID]*Job)
	}

	key := jobKey(cfg.Workdir, cfg.Entry)

	for existingID, existingJob := range d.jobs {
		if jobKey(existingJob.Config.Workdir, existingJob.Config.Entry) == key {
			select {
			case existingJob.StopCh <- struct{}{}:
			default:
			}
			delete(d.jobs, existingID)
			break
		}
	}

	id := newJobID()
	j := NewJob(id, cfg)
	d.jobs[id] = j

	jobCtx := context.Background()
	go j.Run(jobCtx)
	go d.handleJobEvents(j)

	return id, nil
}

func (d *Daemon) ListJobs() []JobSummary {
	d.mu.Lock()
	defer d.mu.Unlock()

	summaries := make([]JobSummary, 0, len(d.jobs)+1)

	daemonSummary := JobSummary{
		ID:            "daemon",
		Name:          "Gold Daemon",
		Status:        StatusRunning,
		PID:           os.Getpid(),
		Port:          d.Port,
		Ports:         []int{d.Port},
		LastErr:       "",
		IsDaemon:      true,
		CanReload:     false,
		ReloadEnabled: false,
		Uptime:        int64(time.Since(d.startedAt).Milliseconds()),
	}
	summaries = append(summaries, daemonSummary)

	for id, j := range d.jobs {
		if j.Status == StatusStopped {
			continue
		}

		ports := j.GetPorts()
		primaryPort := 0
		if len(ports) > 0 {
			primaryPort = ports[0]
		} else if j.Config.Port > 0 {
			primaryPort = j.Config.Port
		}

		summaries = append(summaries, JobSummary{
			ID:            string(id),
			Name:          j.Config.Name,
			Status:        j.Status,
			PID:           j.PID,
			Port:          primaryPort,
			Ports:         ports,
			LastErr:       j.LastErr,
			IsDaemon:      false,
			CanReload:     true,
			ReloadEnabled: j.Config.ReloadEnabled,
			Uptime:        int64(j.GetUptime().Milliseconds()),
		})
	}
	return summaries
}

func (d *Daemon) ReloadJob(id ID) error {
	if id == "daemon" {
		return fmt.Errorf("cannot reload daemon")
	}

	d.mu.Lock()
	j, ok := d.jobs[id]
	d.mu.Unlock()
	if !ok {
		return fmt.Errorf("job %s not found", id)
	}

	if !j.Config.ReloadEnabled {
		return nil
	}

	select {
	case j.ReloadCh <- struct{}{}:
	default:
	}

	return nil
}

func (d *Daemon) StopJob(id ID) error {
	if id == "daemon" {
		d.shutdownOnce.Do(func() {
			close(d.shutdownCh)
		})
		return nil
	}

	d.mu.Lock()
	j, ok := d.jobs[id]
	d.mu.Unlock()
	if !ok {
		return fmt.Errorf("job %s not found", id)
	}

	select {
	case j.StopCh <- struct{}{}:
	default:
	}
	return nil
}

func (d *Daemon) ToggleReload(id ID) error {
	if id == "daemon" {
		return fmt.Errorf("cannot toggle reload for daemon")
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	j, ok := d.jobs[id]
	if !ok {
		return fmt.Errorf("job %s not found", id)
	}

	j.Config.ReloadEnabled = !j.Config.ReloadEnabled
	if j.Config.ReloadEnabled {
		select {
		case j.Logs <- []byte("[gold] hot reload enabled\n"):
		default:
		}
	} else {
		select {
		case j.Logs <- []byte("[gold] hot reload disabled\n"):
		default:
		}
	}
	return nil
}

func (d *Daemon) handleJobEvents(j *Job) {
	for event := range j.Events {
		d.mu.Lock()
		if j, ok := d.jobs[event.JobID]; ok {
			if event.Type == EventBuildFail || event.Type == EventCrashed {
				j.LastErr = event.Msg
			}
		}
		d.mu.Unlock()
	}
}

// handlers

func (d *Daemon) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (d *Daemon) handleJobs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		d.handleListJobs(w, r)
	case http.MethodPost:
		d.handleStartJob(w, r)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (d *Daemon) handleListJobs(w http.ResponseWriter, r *http.Request) {
	jobs := d.ListJobs()

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(jobs); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (d *Daemon) handleStartJob(w http.ResponseWriter, r *http.Request) {
	var req StartJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	cfg := Config{
		Name:           req.Name,
		Workdir:        req.Workdir,
		Entry:          req.Entry,
		Env:            req.Env,
		Port:           req.Port,
		ReloadEnabled:  true,
		AttachTerminal: req.AttachTerminal,
	}

	id, err := d.AddJob(r.Context(), cfg)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to start job: %v", err), http.StatusInternalServerError)
		return
	}

	resp := StartJobResponse{ID: string(id)}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (d *Daemon) handleReloadJob(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	idStr := r.URL.Query().Get("id")
	if idStr == "" {
		http.Error(w, "missing id", http.StatusBadRequest)
		return
	}

	if err := d.ReloadJob(ID(idStr)); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (d *Daemon) handleStopJob(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	idStr := r.URL.Query().Get("id")
	if idStr == "" {
		http.Error(w, "missing id", http.StatusBadRequest)
		return
	}

	if err := d.StopJob(ID(idStr)); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (d *Daemon) handleToggleJob(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	idStr := r.URL.Query().Get("id")
	if idStr == "" {
		http.Error(w, "missing id", http.StatusBadRequest)
		return
	}

	if err := d.ToggleReload(ID(idStr)); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (d *Daemon) handleDashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}

	staticFS, err := fs.Sub(staticFiles, "static")
	if err != nil {
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	indexFile, err := staticFS.Open("index.html")
	if err != nil {
		http.Error(w, "index.html not found", http.StatusNotFound)
		return
	}
	defer indexFile.Close()

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	io.Copy(w, indexFile)
}

func (d *Daemon) gracefulShutdown() {
	d.mu.Lock()
	jobs := make([]*Job, 0, len(d.jobs))
	for _, j := range d.jobs {
		jobs = append(jobs, j)
	}
	d.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for _, j := range jobs {
		wg.Add(1)
		go func(job *Job) {
			defer wg.Done()
			select {
			case job.StopCh <- struct{}{}:
			default:
			}
		}(j)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
	}
}

func (d *Daemon) RemoveJob(id ID) error {
	if id == "daemon" {
		return fmt.Errorf("cannot remove daemon")
	}

	d.mu.Lock()
	j, ok := d.jobs[id]
	if !ok {
		d.mu.Unlock()
		return fmt.Errorf("job %s not found", id)
	}
	d.mu.Unlock()

	select {
	case j.StopCh <- struct{}{}:
	default:
	}

	time.Sleep(100 * time.Millisecond)

	d.mu.Lock()
	delete(d.jobs, id)
	d.mu.Unlock()

	return nil
}

func (d *Daemon) handleShutdown(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	d.shutdownOnce.Do(func() {
		close(d.shutdownCh)
	})

	w.WriteHeader(http.StatusOK)
	w.Write([]byte("shutting down"))
}

func (d *Daemon) handleRemoveJob(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	idStr := r.URL.Query().Get("id")
	if idStr == "" {
		http.Error(w, "missing id", http.StatusBadRequest)
		return
	}

	if err := d.RemoveJob(ID(idStr)); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (d *Daemon) handleJobLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	idStr := r.URL.Query().Get("id")
	if idStr == "" {
		http.Error(w, "missing id", http.StatusBadRequest)
		return
	}

	d.mu.Lock()
	j, ok := d.jobs[ID(idStr)]
	if !ok {
		d.mu.Unlock()
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}
	logsChan := j.Logs
	d.mu.Unlock()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case logLine, ok := <-logsChan:
			if !ok {
				return
			}
			lines := strings.Split(string(logLine), "\n")
			for _, line := range lines {
				if line != "" {
					escaped := strings.ReplaceAll(line, "\r", "")
					fmt.Fprintf(w, "data: %s\n\n", escaped)
					flusher.Flush()
				}
			}
		}
	}
}
