package main

import (
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/fsnotify/fsnotify"
)

var (
	ignoredDirs = []string{".git", "vendor", "node_modules", ".idea", ".vscode", ".cursor"}
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: %s <go-package> [args...]\n", os.Args[0])
		os.Exit(1)
	}

	pkg := os.Args[1]
	appArgs := os.Args[2:]

	binPath := filepath.Join(os.TempDir(), "gold-bin-"+safeName(pkg))

	log.Printf("[gold] watching . for changes, building %q", pkg)

	if err := build(pkg, binPath); err != nil {
		log.Printf("[gold] initial build failed: %v", err)
	} else {
		log.Printf("[gold] initial build ok")
	}

	var mu sync.Mutex
	var currentCmd *exec.Cmd

	startChild := func ()  {
		mu.Lock()
		defer mu.Unlock()

		if currentCmd != nil && currentCmd.Process != nil {
			log.Printf("[gold] stopping existing process (pid=%d)", currentCmd.Process.Pid)
			_ = stopProcess(currentCmd)
		}

		cmd := exec.Command(binPath, appArgs...)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		cmd.Stdin = os.Stdin 

		if err := cmd.Start(); err != nil {
			log.Printf("[gold] failed to start child: %v", err)
			return
		}
		
		log.Printf("[gold] started child (pid=%d)", cmd.Process.Pid)
		currentCmd = cmd
	}

	if fileExists(binPath) {
		startChild()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		s := <-sigCh
		log.Printf("[gold] received signal %s, shutting down", s)

		func() {
			mu.Lock()
			defer mu.Unlock()
			if currentCmd != nil {
				_ = stopProcess(currentCmd)
			}
		}()

		os.Exit(0)
	}()

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		log.Fatalf("fsnotify.NewWatcher %v", err)
	}
	defer watcher.Close()

	if err := watchRecursive(".", watcher); err != nil {
		log.Fatalf("watchRecursive: %v", err)
	}

	changeCh := make(chan struct{}, 1)

	go func() {
		for {
			select {
			case ev, ok := <-watcher.Events:
				if !ok {
					return 
				}
				if shouldReload(ev.Name){
					select {
					case changeCh <- struct{}{}:
					default:
					}
				}
			case err := <-watcher.Errors:
				log.Printf("[gold] watcher error: %v", err)
			}
		}
	}()

	for range changeCh {
		time.Sleep(150 * time.Millisecond) 
		drain(changeCh)

		log.Printf("[gold] change detected, rebuilding...")
		if err := build(pkg, binPath); err != nil {
			log.Printf("[gold] build failed: %v", err)
			continue
		}
		log.Printf("[gold] build ok, restarting child")
		startChild()
	}
}

func build(pkg, out string) error {
	cmd := exec.Command("go", "build", "-o", out, pkg)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func stopProcess(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return nil
	}

	if runtime.GOOS != "windows" {
		_ = cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(done)
		}()
		select {
		case <- done:
			return nil
		case <-time.After(2 * time.Second):
		}
	}
	return cmd.Process.Kill()
}

func watchRecursive(root string, w *fsnotify.Watcher) error {
	return filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := filepath.Base(path)
			for _, ig := range ignoredDirs {
				if name == ig {
					return filepath.SkipDir
				}
			}
			if err := w.Add(path); err != nil {
				return err
			}
		}
		return nil
	})
}

func shouldReload(path string) bool {
	ext := filepath.Ext(path)
	if ext == ".go" { return true; }
	base := filepath.Base(path)
	return base == "go.mod" || base == "go.sum"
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

func safeName(s string) string {
	s = strings.ReplaceAll(s, string(os.PathSeparator), "_")
	s = strings.ReplaceAll(s, " ", "_")
	return s
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
