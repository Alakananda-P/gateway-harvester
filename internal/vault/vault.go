// Package vault owns the four files a provider writes.
//
// Every write is an append-only merge: existing lines are never rewritten or
// reordered, so a crashed run cannot corrupt what a previous run saved.
package vault

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

type Vault struct {
	live      string
	dead      string
	noCredits string
	urlCache  string

	mu        sync.Mutex
	liveSet   map[string]bool
	deadSet   map[string]bool
	noCredSet map[string]bool
	urlSet    map[string]bool
}

func New(live, dead, noCredits, urlCache string) (*Vault, error) {
	v := &Vault{
		live:      live,
		dead:      dead,
		noCredits: noCredits,
		urlCache:  urlCache,
		liveSet:   map[string]bool{},
		deadSet:   map[string]bool{},
		noCredSet: map[string]bool{},
		urlSet:    map[string]bool{},
	}
	for _, f := range []struct {
		p    string
		set  map[string]bool
		keep bool // keep whole line, not just the key
	}{
		{v.live, v.liveSet, false},
		{v.dead, v.deadSet, false},
		{v.noCredits, v.noCredSet, false},
		{v.urlCache, v.urlSet, true},
	} {
		if err := loadInto(f.p, f.set, f.keep); err != nil {
			return nil, err
		}
	}
	return v, nil
}

func loadInto(path string, set map[string]bool, whole bool) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read %s: %w", path, err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		// "#" is a comment; "[" is a summary header such as
		// "[LAST REVALUED: ...] [152 LIVE PAID KEYS] ( Total Credits: 40.2m )".
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "[") {
			continue
		}
		if whole {
			set[line] = true
			continue
		}
		set[keyOf(line)] = true
	}
	return sc.Err()
}

// keyOf extracts the credential from a vault line. Lines look like
// "sk_abc | Tier: pro | credit : 1.2m" or "ghp_abc | no_credits".
func keyOf(line string) string {
	head := strings.TrimSpace(strings.SplitN(line, "|", 2)[0])
	if i := strings.Index(head, "="); i >= 0 {
		head = strings.TrimSpace(head[i+1:])
	}
	return strings.Trim(head, `"'`)
}

func (v *Vault) Known(key string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.liveSet[key] || v.deadSet[key] || v.noCredSet[key]
}

func (v *Vault) KnownURL(u string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.urlSet[u]
}

// AddLive appends a verified key. Returns false when it was already stored.
func (v *Vault) AddLive(key, line string) bool {
	v.mu.Lock()
	if v.liveSet[key] {
		v.mu.Unlock()
		return false
	}
	v.liveSet[key] = true
	v.mu.Unlock()
	return appendLine(v.live, line) == nil
}

func (v *Vault) AddDead(key string) bool {
	v.mu.Lock()
	if v.deadSet[key] {
		v.mu.Unlock()
		return false
	}
	v.deadSet[key] = true
	v.mu.Unlock()
	return appendLine(v.dead, key+" | revoked") == nil
}

func (v *Vault) AddNoCredits(key string) bool {
	v.mu.Lock()
	if v.noCredSet[key] {
		v.mu.Unlock()
		return false
	}
	v.noCredSet[key] = true
	v.mu.Unlock()
	return appendLine(v.noCredits, key+" | no_credits") == nil
}

func (v *Vault) AddURL(u string) bool {
	v.mu.Lock()
	if v.urlSet[u] {
		v.mu.Unlock()
		return false
	}
	v.urlSet[u] = true
	v.mu.Unlock()
	return appendLine(v.urlCache, u) == nil
}

func appendLine(path, line string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(strings.TrimRight(line, "\n") + "\n")
	return err
}

func (v *Vault) Counts() (live, dead, noCred, urls int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.liveSet), len(v.deadSet), len(v.noCredSet), len(v.urlSet)
}

func (v *Vault) Paths() (live, dead, noCred, urls string) {
	return v.live, v.dead, v.noCredits, v.urlCache
}

// RecentLive returns the last n lines of the live file, newest first. It reads
// the file rather than the in-memory set because the set holds keys only and
// the file holds the "key | model" lines the bot wants to show.
func (v *Vault) RecentLive(n int) []string {
	f, err := os.Open(v.live)
	if err != nil {
		return nil
	}
	defer f.Close()

	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "[") {
			continue
		}
		lines = append(lines, line)
	}
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	for i, j := 0, len(lines)-1; i < j; i, j = i+1, j-1 {
		lines[i], lines[j] = lines[j], lines[i]
	}
	return lines
}
