// Package config loads and validates a provider definition.
//
// A provider is two files: config.yaml (mechanical - regexes, queries, paths)
// and verify.go (the one thing YAML cannot express: what "live" means).
package config

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"

	"gopkg.in/yaml.v3"
)

type Pattern struct {
	Regex          string `yaml:"regex"`
	RequireContext bool   `yaml:"require_context"`
	compiled       *regexp.Regexp
}

func (p Pattern) Re() *regexp.Regexp { return p.compiled }

type Search struct {
	Anchors        []string `yaml:"anchors"`
	Extensions     []string `yaml:"extensions"`
	Filenames      []string `yaml:"filenames"`
	Paths          []string `yaml:"paths"`
	SizeShards     []string `yaml:"size_shards"`
	Extra          []string `yaml:"extra"`
	MaxPages       int      `yaml:"max_pages"`
	ExcludePathReg string   `yaml:"exclude_path_regex"`
}

type Scrape struct {
	MaxFileSize int64 `yaml:"max_file_size"`
}

type Vault struct {
	Live      string `yaml:"live"`
	Dead      string `yaml:"dead"`
	NoCredits string `yaml:"no_credits"`
	URLCache  string `yaml:"url_cache"`
}

type Config struct {
	Name            string    `yaml:"name"`
	DisplayName     string    `yaml:"display_name"`
	Patterns        []Pattern `yaml:"patterns"`
	ContextKeywords []string  `yaml:"context_keywords"`
	Search          Search    `yaml:"search"`
	Scrape          Scrape    `yaml:"scrape"`
	Vault           Vault     `yaml:"vault"`
	Concurrency     struct {
		Search int `yaml:"search"`
		Scrape int `yaml:"scrape"`
		Verify int `yaml:"verify"`
	} `yaml:"concurrency"`

	excludePath *regexp.Regexp
	Root        string `yaml:"-"`
}

func (c *Config) ExcludePath() *regexp.Regexp { return c.excludePath }

// Load reads providers/<name>/config.yaml and resolves every vault path against
// root, which is the harvester project directory's parent (git-key_scraper).
func Load(providerDir, root string) (*Config, error) {
	path := filepath.Join(providerDir, "config.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var c Config
	if err := yaml.Unmarshal(raw, &c); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	c.Root = root

	if c.Name == "" {
		return nil, fmt.Errorf("%s: name is required", path)
	}
	if len(c.Patterns) == 0 {
		return nil, fmt.Errorf("%s: at least one pattern is required", path)
	}
	for i := range c.Patterns {
		re, err := regexp.Compile(c.Patterns[i].Regex)
		if err != nil {
			return nil, fmt.Errorf("%s: pattern %d: %w", path, i, err)
		}
		c.Patterns[i].compiled = re
	}
	if len(c.Search.Anchors) == 0 {
		return nil, fmt.Errorf("%s: search.anchors is required", path)
	}
	if c.Search.MaxPages <= 0 {
		c.Search.MaxPages = 10
	}
	if c.Scrape.MaxFileSize <= 0 {
		c.Scrape.MaxFileSize = 500_000
	}
	if c.Concurrency.Search <= 0 {
		c.Concurrency.Search = 4
	}
	if c.Concurrency.Scrape <= 0 {
		c.Concurrency.Scrape = 20
	}
	if c.Concurrency.Verify <= 0 {
		c.Concurrency.Verify = 10
	}

	// A path filter is mandatory: without it the substring behaviour of
	// filename: matching floods the scrape stage with example files.
	if c.Search.ExcludePathReg == "" {
		return nil, fmt.Errorf("%s: search.exclude_path_regex is required (see design: substring match)", path)
	}
	ex, err := regexp.Compile(c.Search.ExcludePathReg)
	if err != nil {
		return nil, fmt.Errorf("%s: exclude_path_regex: %w", path, err)
	}
	c.excludePath = ex

	for _, v := range []struct{ name, p string }{
		{"vault.live", c.Vault.Live},
		{"vault.dead", c.Vault.Dead},
		{"vault.no_credits", c.Vault.NoCredits},
		{"vault.url_cache", c.Vault.URLCache},
	} {
		if v.p == "" {
			return nil, fmt.Errorf("%s: %s is required", path, v.name)
		}
	}
	return &c, nil
}

// Abs resolves a vault path against the project root.
func (c *Config) Abs(p string) string {
	if filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(c.Root, p)
}
