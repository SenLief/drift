package syncer

import (
	"bufio"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/rclone/rclone/fs/filter"
)

var DefaultExcludeRules = []string{
	"- .drift/**",
	"- .agsync/**",
	"- **/.drift-tmp-*",
	"- .drift-tmp-*",
	"- .DS_Store",
	"- Thumbs.db",
	"- desktop.ini",
	"- *.tmp",
	"- *.swp",
}

// expandIgnorePattern converts a user-friendly ignore pattern (such as
// "node_modules", "dist/", "*.log", "/build", or explicit "- foo/**")
// into rclone FilterRule entries that reliably exclude both matching files
// and matching directories with all of their descendants.
func expandIgnorePattern(raw string) []string {
	line := strings.TrimSpace(raw)
	if line == "" || strings.HasPrefix(line, "#") {
		return nil
	}
	prefix := "- "
	switch {
	case strings.HasPrefix(line, "!"):
		prefix = "+ "
		line = strings.TrimSpace(strings.TrimPrefix(line, "!"))
	case strings.HasPrefix(line, "+ "):
		prefix = "+ "
		line = strings.TrimSpace(strings.TrimPrefix(line, "+ "))
	case strings.HasPrefix(line, "- "):
		prefix = "- "
		line = strings.TrimSpace(strings.TrimPrefix(line, "- "))
	}
	if line == "" {
		return nil
	}
	line = filepath.ToSlash(line)
	if strings.HasSuffix(line, "/") {
		dir := strings.TrimSuffix(line, "/")
		if dir == "" {
			return nil
		}
		return []string{prefix + dir + "/**"}
	}
	// Already a recursive glob (e.g. "node_modules/**" or "**/*.log").
	if strings.HasSuffix(line, "/**") || strings.Contains(line, "**") {
		return []string{prefix + line}
	}
	// Wildcard filename patterns like "*.log" or "*.tmp" match files at any depth.
	if strings.ContainsAny(line, "*?[") {
		return []string{prefix + line, prefix + line + "/**"}
	}
	// Plain name or relative path like "node_modules", "dist", or "sub/cache":
	// exclude both a file of that name and a directory with all descendants.
	return []string{prefix + line, prefix + line + "/**"}
}

func loadIgnoreFile(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var rules []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		rules = append(rules, expandIgnorePattern(sc.Text())...)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return rules, nil
}

func BuildFilter(localRoot string, ignoreGit bool, extra []string) (*filter.Filter, error) {
	opt := filter.Opt
	rules := append([]string{}, DefaultExcludeRules...)
	if ignoreGit {
		rules = append(rules, "- .git/**")
	}
	for _, pat := range extra {
		rules = append(rules, expandIgnorePattern(pat)...)
	}
	// .driftignore takes precedence over .gitignore (first-match-wins in rclone filters),
	// allowing repos to force-sync gitignored local files (e.g. "!PROJECT_MEMORY.md")
	// or exclude extra paths from Drift without modifying .gitignore.
	driftIgnoreRules, err := loadIgnoreFile(filepath.Join(localRoot, ".driftignore"))
	if err != nil {
		return nil, err
	}
	rules = append(rules, driftIgnoreRules...)

	gitignoreRules, err := loadIgnoreFile(filepath.Join(localRoot, ".gitignore"))
	if err != nil {
		return nil, err
	}
	rules = append(rules, gitignoreRules...)

	opt.FilterRule = rules
	return filter.NewFilter(&opt)
}
