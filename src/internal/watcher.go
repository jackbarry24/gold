package internal

import (
	"context"
	"os"
	"path/filepath"

	"github.com/fsnotify/fsnotify"
)

var ignoredDirs = []string{".git", "vendor", "node_modules", ".idea", ".vscode", ".cursor"}

func WatchAndNotify(ctx context.Context, workdir string, changed chan<- struct{}) error {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	defer watcher.Close()

	if err := watchRecursive(workdir, watcher); err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-watcher.Events:
			if !ok {
				return nil
			}
			if shouldReload(ev.Name) {
				select {
				case changed <- struct{}{}:
				default:
				}
			}
		case err := <-watcher.Errors:
			if err != nil {
				return err
			}
		}
	}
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
	if ext == ".go" {
		return true
	}
	base := filepath.Base(path)
	return base == "go.mod" || base == "go.sum"
}
