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

const prefix = "B-"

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

// processFolder serially tries each file it receives until one copies
// successfully, then signals main via done and exits. Running per-folder in
// its own goroutine keeps the heavy waitStable/copy off the main event loop,
// which prevents the ReadDirectoryChangesW buffer from overflowing.
func processFolder(dir string, ch <-chan string, done chan<- string, stop <-chan struct{}) {
	defer func() { _ = recover() }()
	tried := map[string]bool{}
	for {
		select {
		case path := <-ch:
			if tried[path] {
				continue
			}
			tried[path] = true
			if !waitStable(path, stop) {
				continue
			}
			if !copyWithRename(path) {
				continue
			}
			select {
			case done <- dir:
			case <-stop:
			}
			return
		case <-stop:
			return
		}
	}
}

func waitStable(path string, stop <-chan struct{}) bool {
	var last int64 = -1
	stable := 0
	for i := 0; i < 30; i++ {
		info, err := os.Stat(path)
		if err != nil {
			return false
		}
		if info.Size() == last {
			stable++
			if stable >= 2 {
				break
			}
		} else {
			stable = 0
			last = info.Size()
		}
		select {
		case <-stop:
			return false
		case <-time.After(200 * time.Millisecond):
		}
	}
	for i := 0; i < 10; i++ {
		f, err := os.OpenFile(path, os.O_RDONLY, 0)
		if err == nil {
			f.Close()
			return true
		}
		select {
		case <-stop:
			return false
		case <-time.After(200 * time.Millisecond):
		}
	}
	return false
}

func copyWithRename(src string) bool {
	base := filepath.Base(src)
	ext := filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	target := filepath.Join(dest, base)
	for i := 1; ; i++ {
		_, err := os.Stat(target)
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil {
			return false
		}
		target = filepath.Join(dest, stem+"_"+strconv.Itoa(i)+ext)
	}
	in, err := os.Open(src)
	if err != nil {
		return false
	}
	defer in.Close()
	out, err := os.Create(target)
	if err != nil {
		return false
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		os.Remove(target)
		return false
	}
	if err := out.Sync(); err != nil {
		out.Close()
		os.Remove(target)
		return false
	}
	out.Close()
	return true
}
