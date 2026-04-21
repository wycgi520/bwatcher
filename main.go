package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

const (
	prefix = "B-"
	wcfExt = ".wcf"
)

var (
	root string
	dest string
)

func main() {
	defer func() { _ = recover() }()

	exe, err := os.Executable()
	if err != nil {
		return
	}
	root = filepath.Dir(exe)
	dest = filepath.Join(root, "WcfFiles")
	if err := os.MkdirAll(dest, 0755); err != nil {
		return
	}

	// Auto-recover: if the watcher dies (buffer overflow, invalidated handle
	// etc.), rebuild it and keep running. Pre-existing B- folders are NOT
	// re-attached after recovery — only newly created ones are monitored.
	for {
		runWatch()
		time.Sleep(2 * time.Second)
	}
}

type folder struct {
	ch chan string
}

func runWatch() {
	defer func() { _ = recover() }()

	w, err := fsnotify.NewWatcher()
	if err != nil {
		return
	}
	defer w.Close()
	if err := w.Add(root); err != nil {
		return
	}

	var mu sync.Mutex
	watched := map[string]*folder{}
	done := make(chan string, 128)
	stop := make(chan struct{})
	defer close(stop)

	for {
		select {
		case ev, ok := <-w.Events:
			if !ok {
				return
			}
			handleEvent(w, ev, &mu, watched, done, stop)
		case dir := <-done:
			mu.Lock()
			_ = w.Remove(dir)
			delete(watched, dir)
			mu.Unlock()
		case _, ok := <-w.Errors:
			if !ok {
				return
			}
		}
	}
}

func handleEvent(w *fsnotify.Watcher, ev fsnotify.Event, mu *sync.Mutex, watched map[string]*folder, done chan<- string, stop <-chan struct{}) {
	// A. New B- folder created directly under root.
	if ev.Op&fsnotify.Create != 0 &&
		filepath.Dir(ev.Name) == root &&
		strings.HasPrefix(filepath.Base(ev.Name), prefix) {
		if info, err := os.Stat(ev.Name); err == nil && info.IsDir() {
			mu.Lock()
			if _, exists := watched[ev.Name]; !exists {
				if w.Add(ev.Name) == nil {
					f := &folder{ch: make(chan string, 64)}
					watched[ev.Name] = f
					go processFolder(ev.Name, f.ch, done, stop)
					// Cover the race where a file landed between folder
					// creation and our Add — enqueue what's already inside.
					if entries, err := os.ReadDir(ev.Name); err == nil {
						for _, e := range entries {
							if e.IsDir() {
								continue
							}
							select {
							case f.ch <- filepath.Join(ev.Name, e.Name()):
							default:
							}
						}
					}
				}
			}
			mu.Unlock()
			return
		}
	}

	// B. File event inside an already-watched B- folder.
	if ev.Op&(fsnotify.Create|fsnotify.Write) == 0 {
		return
	}
	parent := filepath.Dir(ev.Name)
	mu.Lock()
	f, ok := watched[parent]
	mu.Unlock()
	if !ok {
		return
	}
	info, err := os.Stat(ev.Name)
	if err != nil || info.IsDir() {
		return
	}
	select {
	case f.ch <- ev.Name:
	default:
	}
}

// processFolder waits until a .wcf file is observed in dir, then waits for the
// folder contents to stop changing, and finally copies the whole folder (tree)
// into dest. Running per-folder in its own goroutine keeps the heavy
// stability/copy work off the main event loop, which prevents the
// ReadDirectoryChangesW buffer from overflowing.
func processFolder(dir string, ch <-chan string, done chan<- string, stop <-chan struct{}) {
	defer func() { _ = recover() }()

	if !awaitWcf(dir, ch, stop) {
		return
	}
	if !waitFolderStable(dir, stop) {
		return
	}
	if !copyDirWithRename(dir) {
		return
	}
	select {
	case done <- dir:
	case <-stop:
	}
}

// awaitWcf returns true once a .wcf file is visible in dir. It first scans
// whatever is already on disk (covers races / pre-existing files), then blocks
// on channel events until one arrives.
func awaitWcf(dir string, ch <-chan string, stop <-chan struct{}) bool {
	if hasWcfFile(dir) {
		return true
	}
	for {
		select {
		case path := <-ch:
			if strings.EqualFold(filepath.Ext(path), wcfExt) {
				return true
			}
			// Folder may have been populated via a non-.wcf event; re-check.
			if hasWcfFile(dir) {
				return true
			}
		case <-stop:
			return false
		}
	}
}

func hasWcfFile(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if strings.EqualFold(filepath.Ext(e.Name()), wcfExt) {
			return true
		}
	}
	return false
}

// waitFolderStable waits until the folder tree (file count + total size) stops
// changing for two consecutive samples, then verifies every file can be opened
// for reading (i.e. no writer still holds an exclusive handle on Windows).
func waitFolderStable(dir string, stop <-chan struct{}) bool {
	var lastCount int
	var lastSize int64 = -1
	stable := 0
	for i := 0; i < 60; i++ {
		count, size, err := folderStats(dir)
		if err != nil {
			return false
		}
		if count == lastCount && size == lastSize {
			stable++
			if stable >= 2 {
				break
			}
		} else {
			stable = 0
			lastCount = count
			lastSize = size
		}
		select {
		case <-stop:
			return false
		case <-time.After(300 * time.Millisecond):
		}
	}
	return allFilesReadable(dir, stop)
}

func folderStats(dir string) (int, int64, error) {
	var count int
	var size int64
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		count++
		size += info.Size()
		return nil
	})
	return count, size, err
}

func allFilesReadable(dir string, stop <-chan struct{}) bool {
	for attempt := 0; attempt < 10; attempt++ {
		failed := false
		_ = filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				failed = true
				return filepath.SkipDir
			}
			if info.IsDir() {
				return nil
			}
			f, err := os.OpenFile(path, os.O_RDONLY, 0)
			if err != nil {
				failed = true
				return filepath.SkipDir
			}
			f.Close()
			return nil
		})
		if !failed {
			return true
		}
		select {
		case <-stop:
			return false
		case <-time.After(300 * time.Millisecond):
		}
	}
	return false
}

// copyDirWithRename copies src into dest/<basename>, suffixing _N if the
// target name already exists, and recursively copies the whole tree.
func copyDirWithRename(src string) bool {
	base := filepath.Base(src)
	target := filepath.Join(dest, base)
	for i := 1; ; i++ {
		_, err := os.Stat(target)
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil {
			return false
		}
		target = filepath.Join(dest, base+"_"+strconv.Itoa(i))
	}
	if err := copyTree(src, target); err != nil {
		_ = os.RemoveAll(target)
		return false
	}
	return true
}

func copyTree(src, dst string) error {
	info, err := os.Stat(src)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dst, info.Mode()|0755); err != nil {
		return err
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	for _, e := range entries {
		sp := filepath.Join(src, e.Name())
		dp := filepath.Join(dst, e.Name())
		if e.IsDir() {
			if err := copyTree(sp, dp); err != nil {
				return err
			}
			continue
		}
		if err := copyFile(sp, dp); err != nil {
			return err
		}
	}
	return nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		os.Remove(dst)
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		os.Remove(dst)
		return err
	}
	return out.Close()
}
