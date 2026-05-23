package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/fsnotify/fsnotify"
)

const (
	bPrefix         = "B-"
	rule2Prefix     = "B-001P"
	bxxxxLen        = 6 // "B-" + 4-char XXXX
	wcfExt          = ".wcf"
	datExt          = ".dat"
	wglSuffix       = ".wgl"
	externalBase    = `C:\Users\firstRecvPath`
	specialDest     = externalBase + `\B-001P`
	specialOrigDest = externalBase + `\B-001P.wgl`
	rescanEvery     = 5 * time.Second
	rescanBatch     = 64
	heartbeatEvery  = 10 * time.Minute
)

var root string
var logMu sync.Mutex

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

// runLoop keeps a watcher alive for srcDir; if the underlying fsnotify watcher
// dies (buffer overflow, invalidated handle, etc.) it is rebuilt and the
// periodic scan catches eligible folders that were missed by events.
func runLoop(wg *sync.WaitGroup, srcDir string, c classifier) {
	defer wg.Done()
	for {
		func() {
			defer func() {
				if r := recover(); r != nil {
					logf("[%s] run loop panic: %v", srcTag(srcDir), r)
				}
			}()
			runWatch(srcDir, c)
		}()
		time.Sleep(2 * time.Second)
	}
}

// classifyWcf decides what to do with a new folder seen under WcfFiles.
// Rule 2: "B-001P" prefix: nested under the fixed external "B-001P" parent,
// wait for .wcf. Rule 3: "B-XXXX" prefix where XXXX is 4 chars and not all
// digits: nested under both <root>/B-XXXX and <externalBase>/B-XXXX, wait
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
// OriginalFiles. "B-001P" prefix: nested under the fixed external
// "B-001P.wgl" parent, wait for .dat. Otherwise "B-XXXX" prefix where XXXX is
// 4 chars and not all digits: nested under both <root>/B-XXXX.wgl and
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

// srcTag returns a short label ("wcf" / "orig") derived from the source dir,
// used as a per-line prefix so logs are scannable without full paths.
func srcTag(srcDir string) string {
	switch filepath.Base(srcDir) {
	case "WcfFiles":
		return "wcf"
	case "OriginalFiles":
		return "orig"
	default:
		return filepath.Base(srcDir)
	}
}

// shortTarget collapses a target path to "ext:..." or "local:..." relative to
// the known roots; the full path is kept only as a fallback so unexpected
// destinations remain debuggable.
func shortTarget(target string) string {
	if strings.HasPrefix(target, externalBase) {
		if rel, err := filepath.Rel(externalBase, target); err == nil {
			return "ext:" + rel
		}
	}
	if root != "" && strings.HasPrefix(target, root) {
		if rel, err := filepath.Rel(root, target); err == nil {
			return "local:" + rel
		}
	}
	return target
}

func logf(format string, args ...any) {
	if root == "" {
		return
	}
	logMu.Lock()
	defer logMu.Unlock()

	f, err := os.OpenFile(filepath.Join(root, "bwatcher.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return
	}
	defer f.Close()

	msg := fmt.Sprintf(format, args...)
	msg = strings.TrimRight(msg, "\r\n")
	_, _ = f.WriteString(time.Now().Format("2006-01-02 15:04:05.000") + " " + msg + "\r\n")
}

func runWatch(srcDir string, c classifier) {
	tag := srcTag(srcDir)
	defer func() {
		if r := recover(); r != nil {
			logf("[%s] watcher panic: %v", tag, r)
		}
	}()

	w, err := fsnotify.NewWatcher()
	if err != nil {
		logf("[%s] new watcher failed: %v", tag, err)
		return
	}
	defer w.Close()
	if err := w.Add(srcDir); err != nil {
		logf("[%s] watch source failed: %v", tag, err)
		return
	}

	var mu sync.Mutex
	watched := map[string]*folder{}
	stop := make(chan struct{})
	defer close(stop)

	logf("[%s] watching", tag)
	go superviseScanLoop(w, srcDir, c, &mu, watched, stop)

	for {
		select {
		case ev, ok := <-w.Events:
			if !ok {
				logf("[%s] event channel closed; rebuilding watcher", tag)
				return
			}
			handleEvent(w, ev, srcDir, c, &mu, watched, stop)
		case err, ok := <-w.Errors:
			if !ok {
				logf("[%s] error channel closed; rebuilding watcher", tag)
				return
			}
			if err != nil {
				logf("[%s] watcher error: %v", tag, err)
			}
		}
	}
}

func handleEvent(w *fsnotify.Watcher, ev fsnotify.Event, srcDir string, c classifier, mu *sync.Mutex, watched map[string]*folder, stop <-chan struct{}) {
	// A. New folder created directly under the source directory.
	if ev.Op&fsnotify.Create != 0 && filepath.Dir(ev.Name) == srcDir {
		if rule, ok := c(filepath.Base(ev.Name)); ok {
			if info, err := os.Stat(ev.Name); err == nil && info.IsDir() {
				startFolder(w, srcDir, ev.Name, rule, true, mu, watched, stop)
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

func superviseScanLoop(w *fsnotify.Watcher, srcDir string, c classifier, mu *sync.Mutex, watched map[string]*folder, stop <-chan struct{}) {
	tag := srcTag(srcDir)
	for {
		stopped := scanLoop(w, srcDir, c, mu, watched, stop)
		if stopped {
			return
		}
		select {
		case <-stop:
			return
		case <-time.After(2 * time.Second):
			logf("[%s] scan loop restarting", tag)
		}
	}
}

// scanLoop runs the periodic source-dir scan in its own goroutine so a slow
// scan never stalls the fsnotify event loop (a stalled loop lets the Windows
// kernel buffer overflow and silently drops events).
func scanLoop(w *fsnotify.Watcher, srcDir string, c classifier, mu *sync.Mutex, watched map[string]*folder, stop <-chan struct{}) (stopped bool) {
	tag := srcTag(srcDir)
	defer func() {
		if r := recover(); r != nil {
			logf("[%s] scan loop panic: %v", tag, r)
			stopped = false
		}
	}()

	missingExtLogged := map[string]struct{}{}
	lastHeartbeat := time.Now()

	scanOnce(w, srcDir, c, mu, watched, stop, missingExtLogged)

	ticker := time.NewTicker(rescanEvery)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			scanOnce(w, srcDir, c, mu, watched, stop, missingExtLogged)
			if time.Since(lastHeartbeat) >= heartbeatEvery {
				logf("[%s] scan heartbeat", tag)
				lastHeartbeat = time.Now()
			}
		case <-stop:
			return true
		}
	}
}

// scanOnce walks the source dir once and kicks off processFolder goroutines
// for any eligible folder whose targets are not all present. Every pass
// re-stats targets so a manually deleted target is picked up and re-copied on
// the next tick.
func scanOnce(w *fsnotify.Watcher, srcDir string, c classifier, mu *sync.Mutex, watched map[string]*folder, stop <-chan struct{}, missingExtLogged map[string]struct{}) {
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		logf("[%s] scan failed: %v", srcTag(srcDir), err)
		return
	}
	tag := srcTag(srcDir)
	started := 0
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		name := e.Name()
		rule, ok := c(name)
		if !ok {
			continue
		}
		dir := filepath.Join(srcDir, name)
		missing := missingTargetDirs(rule)
		if len(missing) == 0 {
			delete(missingExtLogged, dir)
			continue
		}
		if !hasFileExt(dir, rule.waitExt) {
			if _, logged := missingExtLogged[dir]; !logged {
				logf("[%s] %s waiting for %s (%d target(s) pending)", tag, name, rule.waitExt, len(missing))
				missingExtLogged[dir] = struct{}{}
			}
			continue
		}
		delete(missingExtLogged, dir)
		if startFolder(w, srcDir, dir, rule, false, mu, watched, stop) {
			started++
			if started >= rescanBatch {
				return
			}
		}
	}
}

func startFolder(w *fsnotify.Watcher, srcDir, dir string, rule copyRule, watch bool, mu *sync.Mutex, watched map[string]*folder, stop <-chan struct{}) bool {
	missing := missingTargetDirs(rule)
	if len(missing) == 0 {
		return false
	}

	tag := srcTag(srcDir)
	name := filepath.Base(dir)

	mu.Lock()
	if _, exists := watched[dir]; exists {
		mu.Unlock()
		return false
	}
	f := &folder{ch: make(chan string, 64), rule: rule}
	if watch {
		if err := w.Add(dir); err != nil {
			mu.Unlock()
			logf("[%s] %s watch failed: %v", tag, name, err)
			return false
		}
	}
	watched[dir] = f
	mu.Unlock()

	trigger := "scan"
	if watch {
		trigger = "event"
	}
	go processFolder(w, mu, watched, srcDir, dir, rule, f.ch, stop)
	logf("[%s] %s queued via %s (wait %s, %d target(s) pending)", tag, name, trigger, rule.waitExt, len(missing))

	if watch {
		enqueueExistingFiles(dir, f.ch)
	}
	return true
}

func enqueueExistingFiles(dir string, ch chan<- string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		select {
		case ch <- filepath.Join(dir, e.Name()):
		default:
		}
	}
}

// processFolder waits until the gating extension is seen in dir, waits for the
// folder contents to stop changing, then copies the whole tree to the rule's
// target path. The deferred cleanup releases the watched-map entry and the
// fsnotify watch so the next scan can retry (or so the same dir can be
// processed again if recreated).
func processFolder(w *fsnotify.Watcher, mu *sync.Mutex, watched map[string]*folder, srcDir, dir string, rule copyRule, ch <-chan string, stop <-chan struct{}) {
	tag := srcTag(srcDir)
	name := filepath.Base(dir)
	defer func() {
		if r := recover(); r != nil {
			logf("[%s] %s process panic: %v", tag, name, r)
		}
		mu.Lock()
		_ = w.Remove(dir)
		delete(watched, dir)
		mu.Unlock()
	}()

	if len(missingTargetDirs(rule)) == 0 {
		return
	}
	if !awaitExt(dir, rule.waitExt, ch, stop) {
		logf("[%s] %s aborted: %s not seen before stop", tag, name, rule.waitExt)
		return
	}
	logf("[%s] %s %s ready, waiting for stable", tag, name, rule.waitExt)
	if !waitFolderStable(dir, stop) {
		logf("[%s] %s not stable/readable, will retry on next scan", tag, name)
		return
	}
	targets := missingTargetDirs(rule)
	logf("[%s] %s stable, copying to %d target(s)", tag, name, len(targets))
	for _, target := range targets {
		if !copyDirTo(tag, name, dir, target) {
			return
		}
	}
	logf("[%s] %s all targets done", tag, name)
}

// awaitExt returns true once a file with the given extension is visible in
// dir. It scans whatever is already on disk, then keeps polling as a fallback
// in case a filesystem event is dropped while also reacting to watcher events.
func awaitExt(dir, ext string, ch <-chan string, stop <-chan struct{}) bool {
	if hasFileExt(dir, ext) {
		return true
	}
	poll := time.NewTicker(rescanEvery)
	defer poll.Stop()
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
		case <-poll.C:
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
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, 0, err
	}
	var count int
	var size int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return 0, 0, err
		}
		count++
		size += info.Size()
	}
	return count, size, nil
}

func allFilesReadable(dir string, stop <-chan struct{}) bool {
	for attempt := 0; attempt < 10; attempt++ {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return false
		}
		failed := false
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			f, err := os.OpenFile(filepath.Join(dir, e.Name()), os.O_RDONLY, 0)
			if err != nil {
				failed = true
				break
			}
			f.Close()
		}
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

func missingTargetDirs(rule copyRule) []string {
	var missing []string
	for _, target := range rule.targetDirs {
		if targetMissing(target) {
			missing = append(missing, target)
		}
	}
	return missing
}

func targetMissing(path string) bool {
	_, err := os.Stat(path)
	return errors.Is(err, os.ErrNotExist)
}

// copyDirTo copies src into target only when that exact target is missing.
// tag/name are passed in so log lines stay short instead of repeating the full
// source path on every line.
func copyDirTo(tag, name, src, target string) bool {
	if !targetMissing(target) {
		return true
	}
	if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
		logf("[%s] %s mkdir parent failed for %s: %v", tag, name, shortTarget(target), err)
		return false
	}
	if err := copyTree(src, target); err != nil {
		_ = os.RemoveAll(target)
		logf("[%s] %s copy failed -> %s: %v", tag, name, shortTarget(target), err)
		return false
	}
	logf("[%s] %s copied -> %s", tag, name, shortTarget(target))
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
