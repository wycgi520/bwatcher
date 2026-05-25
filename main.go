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

// runLoop scans srcDir periodically. This trades instant fsnotify events for a
// small delay, but avoids watcher buffer overflows and per-folder watcher
// cleanup getting stuck.
func runLoop(wg *sync.WaitGroup, srcDir string, c classifier) {
	defer wg.Done()
	tag := srcTag(srcDir)
	active := map[string]struct{}{}
	done := make(chan string, rescanBatch*4)
	missingExtLogged := map[string]struct{}{}
	ticker := time.NewTicker(rescanEvery)
	defer ticker.Stop()
	lastHeartbeat := time.Now()

	logf("[%s] scanning every %s", tag, rescanEvery)

	for {
		func() {
			defer func() {
				if r := recover(); r != nil {
					logf("[%s] scan pass panic: %v", tag, r)
				}
			}()
			drainDone(active, done)
			scanOnce(srcDir, c, active, done, missingExtLogged)
			if time.Since(lastHeartbeat) >= heartbeatEvery {
				logf("[%s] scan heartbeat", tag)
				lastHeartbeat = time.Now()
			}
		}()

		select {
		case <-ticker.C:
		case dir := <-done:
			delete(active, dir)
		}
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

func drainDone(active map[string]struct{}, done <-chan string) {
	for {
		select {
		case dir := <-done:
			delete(active, dir)
		default:
			return
		}
	}
}

// scanOnce walks the source dir once and starts processFolder goroutines for
// eligible folders whose targets are not all present. Every pass re-stats
// targets so a manually deleted target is picked up and copied again.
func scanOnce(srcDir string, c classifier, active map[string]struct{}, done chan<- string, missingExtLogged map[string]struct{}) {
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
		if _, exists := active[dir]; exists {
			continue
		}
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
		active[dir] = struct{}{}
		go processFolder(srcDir, dir, rule, done)
		logf("[%s] %s queued via scan (wait %s, %d target(s) pending)", tag, name, rule.waitExt, len(missing))
		started++
		if started >= rescanBatch {
			return
		}
	}
}

// processFolder re-checks the gating extension, waits for the folder contents
// to stop changing, then copies the whole tree to the rule's missing targets.
func processFolder(srcDir, dir string, rule copyRule, done chan<- string) {
	tag := srcTag(srcDir)
	name := filepath.Base(dir)
	defer func() {
		if r := recover(); r != nil {
			logf("[%s] %s process panic: %v", tag, name, r)
		}
		done <- dir
	}()

	if len(missingTargetDirs(rule)) == 0 {
		return
	}
	if !hasFileExt(dir, rule.waitExt) {
		logf("[%s] %s skipped: %s disappeared before processing", tag, name, rule.waitExt)
		return
	}
	logf("[%s] %s %s ready, waiting for stable", tag, name, rule.waitExt)
	if !waitFolderStable(dir) {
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
func waitFolderStable(dir string) bool {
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
		time.Sleep(300 * time.Millisecond)
	}
	return allFilesReadable(dir)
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

func allFilesReadable(dir string) bool {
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
		time.Sleep(300 * time.Millisecond)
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
