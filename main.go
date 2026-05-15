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
	"unicode"

	"github.com/fsnotify/fsnotify"
)

const (
	bPrefix     = "B-"
	rule2Prefix = "B-001P"
	bxxxxLen    = 6 // "B-" + 4-char XXXX
	wcfExt          = ".wcf"
	datExt          = ".dat"
	wglSuffix       = ".wgl"
	externalBase    = `C:\Users\firstRecvPath`
	specialDest     = externalBase + `\B-001P`
	specialOrigDest = externalBase + `\B-001P.wgl`
)

var root string

type copyRule struct {
	waitExt    string   // extension that must appear before copying
	targetDirs []string // absolute target paths (folders to create and copy into)
}

type classifier func(name string) (copyRule, bool)

type folder struct {
	ch   chan string
	rule copyRule
}

func main() {
	defer func() { _ = recover() }()

	exe, err := os.Executable()
	if err != nil {
		return
	}
	root = filepath.Dir(exe)

	wcfSrc := filepath.Join(root, "WcfFiles")
	origSrc := filepath.Join(root, "OriginalFiles")
	if err := os.MkdirAll(wcfSrc, 0755); err != nil {
		return
	}
	if err := os.MkdirAll(origSrc, 0755); err != nil {
		return
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go runLoop(&wg, wcfSrc, classifyWcf)
	go runLoop(&wg, origSrc, classifyOriginal)
	wg.Wait()
}

// runLoop keeps a watcher alive for srcDir — if the underlying fsnotify watcher
// dies (buffer overflow, invalidated handle, etc.) it is rebuilt. Pre-existing
// folders are NOT re-attached on recovery; only new creations are monitored.
func runLoop(wg *sync.WaitGroup, srcDir string, c classifier) {
	defer wg.Done()
	defer func() { _ = recover() }()
	for {
		runWatch(srcDir, c)
		time.Sleep(2 * time.Second)
	}
}

// classifyWcf decides what to do with a new folder seen under WcfFiles.
// Rule 2: "B-001P" prefix → nested under the fixed external "B-001P" parent,
// wait for .wcf. Rule 3: "B-XXXX" prefix where XXXX is 4 chars and not all
// digits → nested under both <root>/B-XXXX and <externalBase>/B-XXXX, wait
// for .wcf.
func classifyWcf(name string) (copyRule, bool) {
	if strings.HasPrefix(name, rule2Prefix) {
		return copyRule{waitExt: wcfExt, targetDirs: []string{filepath.Join(specialDest, name)}}, true
	}
	if !matchesBXXXX(name) {
		return copyRule{}, false
	}
	parent := name[:bxxxxLen]
	return copyRule{waitExt: wcfExt, targetDirs: []string{
		filepath.Join(root, parent, name),
		filepath.Join(externalBase, parent, name),
	}}, true
}

// classifyOriginal decides what to do with a new folder seen under
// OriginalFiles. "B-001P" prefix → nested under the fixed external
// "B-001P.wgl" parent, wait for .dat. Otherwise "B-XXXX" prefix where XXXX is
// 4 chars and not all digits → nested under both <root>/B-XXXX.wgl and
// <externalBase>/B-XXXX.wgl, wait for .dat.
func classifyOriginal(name string) (copyRule, bool) {
	if strings.HasPrefix(name, rule2Prefix) {
		return copyRule{waitExt: datExt, targetDirs: []string{filepath.Join(specialOrigDest, name)}}, true
	}
	if !matchesBXXXX(name) {
		return copyRule{}, false
	}
	parent := name[:bxxxxLen] + wglSuffix
	return copyRule{waitExt: datExt, targetDirs: []string{
		filepath.Join(root, parent, name),
		filepath.Join(externalBase, parent, name),
	}}, true
}

func matchesBXXXX(name string) bool {
	if len(name) < bxxxxLen {
		return false
	}
	if !strings.HasPrefix(name, bPrefix) {
		return false
	}
	return hasLetter(name[len(bPrefix):bxxxxLen])
}

func hasLetter(s string) bool {
	for _, r := range s {
		if unicode.IsLetter(r) {
			return true
		}
	}
	return false
}

func runWatch(srcDir string, c classifier) {
	defer func() { _ = recover() }()

	w, err := fsnotify.NewWatcher()
	if err != nil {
		return
	}
	defer w.Close()
	if err := w.Add(srcDir); err != nil {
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
			handleEvent(w, ev, srcDir, c, &mu, watched, done, stop)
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

func handleEvent(w *fsnotify.Watcher, ev fsnotify.Event, srcDir string, c classifier, mu *sync.Mutex, watched map[string]*folder, done chan<- string, stop <-chan struct{}) {
	// A. New folder created directly under the source directory.
	if ev.Op&fsnotify.Create != 0 && filepath.Dir(ev.Name) == srcDir {
		if rule, ok := c(filepath.Base(ev.Name)); ok {
			if info, err := os.Stat(ev.Name); err == nil && info.IsDir() {
				mu.Lock()
				if _, exists := watched[ev.Name]; !exists {
					if w.Add(ev.Name) == nil {
						f := &folder{ch: make(chan string, 64), rule: rule}
						watched[ev.Name] = f
						go processFolder(ev.Name, rule, f.ch, done, stop)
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
	}

	// B. File event inside an already-watched folder.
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

// processFolder waits until the gating extension is seen in dir, waits for the
// folder contents to stop changing, then copies the whole tree to the rule's
// target path. Running per-folder in its own goroutine keeps the
// stability/copy work off the main event loop, which prevents the
// ReadDirectoryChangesW buffer from overflowing.
func processFolder(dir string, rule copyRule, ch <-chan string, done chan<- string, stop <-chan struct{}) {
	defer func() { _ = recover() }()

	if !awaitExt(dir, rule.waitExt, ch, stop) {
		return
	}
	if !waitFolderStable(dir, stop) {
		return
	}
	for _, target := range rule.targetDirs {
		if !copyDirTo(dir, target) {
			return
		}
	}
	select {
	case done <- dir:
	case <-stop:
	}
}

// awaitExt returns true once a file with the given extension is visible in
// dir. It first scans whatever is already on disk (covers races / pre-existing
// files), then blocks on channel events until one arrives.
func awaitExt(dir, ext string, ch <-chan string, stop <-chan struct{}) bool {
	if hasFileExt(dir, ext) {
		return true
	}
	for {
		select {
		case path := <-ch:
			if strings.EqualFold(filepath.Ext(path), ext) {
				return true
			}
			// Folder may have been populated via a non-matching event; re-check.
			if hasFileExt(dir, ext) {
				return true
			}
		case <-stop:
			return false
		}
	}
}

func hasFileExt(dir, ext string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if strings.EqualFold(filepath.Ext(e.Name()), ext) {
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

// copyDirTo copies src into target, inserting "_N" before any trailing
// extension if target already exists, and recursively copies the whole tree.
func copyDirTo(src, target string) bool {
	uniqueTarget := target
	for i := 1; ; i++ {
		_, err := os.Stat(uniqueTarget)
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil {
			return false
		}
		uniqueTarget = suffixBeforeExt(target, "_"+strconv.Itoa(i))
	}
	if err := os.MkdirAll(filepath.Dir(uniqueTarget), 0755); err != nil {
		return false
	}
	if err := copyTree(src, uniqueTarget); err != nil {
		_ = os.RemoveAll(uniqueTarget)
		return false
	}
	return true
}

// suffixBeforeExt inserts suffix before the final extension of path's base.
// e.g. "foo/B-ABCD.wgl" + "_1" → "foo/B-ABCD_1.wgl"; "foo/B-ABCD" + "_1" →
// "foo/B-ABCD_1".
func suffixBeforeExt(path, suffix string) string {
	dir := filepath.Dir(path)
	base := filepath.Base(path)
	ext := filepath.Ext(base)
	return filepath.Join(dir, strings.TrimSuffix(base, ext)+suffix+ext)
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
