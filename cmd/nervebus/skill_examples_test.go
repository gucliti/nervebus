package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/testutil"
)

type shellWord struct {
	text   string
	quoted bool
}

// splitShell splits a shell line into words, honouring quotes, and cuts the line at an
// unquoted comment. It is only as smart as the skill examples need.
func splitShell(line string) []shellWord {
	var words []shellWord
	var cur strings.Builder
	var quote rune
	inWord, quoted := false, false
	flush := func() {
		if inWord {
			words = append(words, shellWord{cur.String(), quoted})
		}
		cur.Reset()
		inWord, quoted = false, false
	}
	for _, r := range line {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '"' || r == '\'':
			quote, inWord, quoted = r, true, true
		case r == ' ' || r == '\t':
			flush()
		case r == '#' && !inWord:
			flush()
			return words
		default:
			cur.WriteRune(r)
			inWord = true
		}
	}
	flush()
	return words
}

// skillExamples returns every fenced bash/sh line of the skill files, with `\` continuations
// joined, as file:line labelled commands.
func skillExamples(t *testing.T) (labels, lines []string) {
	t.Helper()
	root := filepath.Join(testutil.RepoRoot(), "skills", "nervebus")
	files, _ := filepath.Glob(filepath.Join(root, "references", "*.md"))
	files = append(files, filepath.Join(root, "SKILL.md"))
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		inShell, pending, start := false, "", 0
		for i, l := range strings.Split(string(raw), "\n") {
			trim := strings.TrimSpace(l)
			if strings.HasPrefix(trim, "```") {
				lang := strings.TrimPrefix(trim, "```")
				inShell = !inShell && (lang == "bash" || lang == "sh")
				pending = ""
				continue
			}
			if !inShell {
				continue
			}
			if pending == "" {
				start = i + 1
			}
			if strings.HasSuffix(trim, `\`) {
				pending += strings.TrimSuffix(trim, `\`) + " "
				continue
			}
			labels = append(labels, filepath.Base(f)+":"+strconv.Itoa(start))
			lines = append(lines, pending+trim)
			pending = ""
		}
	}
	return labels, lines
}

var binaryWord = regexp.MustCompile(`^(\$NERVEBUS|\$\{NERVEBUS\}|nervebus|\./bin/nervebus)$`)

// invocations splits a line at unquoted | && ; and returns the words after each nervebus binary.
func invocations(words []shellWord) [][]shellWord {
	var out [][]shellWord
	var seg []shellWord
	flush := func() {
		if len(seg) > 0 && binaryWord.MatchString(seg[0].text) {
			out = append(out, seg[1:])
		}
		seg = nil
	}
	for _, w := range words {
		if !w.quoted && (w.text == "|" || w.text == "&&" || w.text == ";") {
			flush()
			continue
		}
		seg = append(seg, w)
	}
	flush()
	return out
}

// flagTable reads a command's flags from its real -h output: name -> takes a value.
func flagTable(t *testing.T, path []string) map[string]bool {
	t.Helper()
	usage, _ := helpUsage(t, path, "-h")
	table := map[string]bool{}
	for _, line := range strings.Split(usage, "\n") {
		if m := regexp.MustCompile(`^  -(\S+)(?: (\S+))?$`).FindStringSubmatch(line); m != nil {
			table[m[1]] = m[2] != ""
		}
	}
	return table
}

// groupDepth is the number of words after a grouped command that select its verb.
var groupDepth = map[string]int{"admin": 2, "review": 1, "auth": 1}

// TestSkillExamplesMatchCLI runs every fenced shell example of the skill against the
// CLI's real flag tables, so a doc that names a removed or misspelled flag fails the build.
func TestSkillExamplesMatchCLI(t *testing.T) {
	known := map[string]bool{}
	for _, p := range cliPaths() {
		known[strings.Join(p, " ")] = true
	}
	flags := map[string]map[string]bool{}
	labels, lines := skillExamples(t)
	checked := 0
	for i, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "NERVEBUS=") {
			continue
		}
		for _, args := range invocations(splitShell(line)) {
			checked++
			checkExample(t, labels[i], args, known, flags)
		}
	}
	if checked < 30 {
		t.Fatalf("only %d skill examples were checked; the extractor is broken", checked)
	}
}

func checkExample(t *testing.T, label string, args []shellWord, known map[string]bool, flags map[string]map[string]bool) {
	t.Helper()
	if len(args) == 0 || args[0].quoted {
		return
	}
	path := []string{args[0].text}
	rest := args[1:]
	for n := groupDepth[path[0]]; n > 0 && len(rest) > 0; n-- {
		path, rest = append(path, rest[0].text), rest[1:]
	}
	key := strings.Join(path, " ")
	if strings.ContainsAny(key, "|<[") {
		return // "list|add|rm" style alternation in prose, not one command
	}
	if !known[key] {
		if path[0] == "help" || path[0] == "-h" || path[0] == "--help" || path[0] == "-v" {
			return
		}
		t.Errorf("%s: %q is not a nervebus command", label, key)
		return
	}
	if flags[key] == nil {
		flags[key] = flagTable(t, path)
	}
	scanExampleFlags(t, label, key, rest, flags[key])
}

func scanExampleFlags(t *testing.T, label, key string, rest []shellWord, table map[string]bool) {
	t.Helper()
	var kind, lastN, once, timeout bool
	for i := 0; i < len(rest); i++ {
		w := rest[i]
		if !w.quoted && (w.text == "--" || strings.HasPrefix(w.text, "<") || strings.HasPrefix(w.text, ">") || strings.HasPrefix(w.text, "2>")) {
			break
		}
		if w.quoted || !strings.HasPrefix(w.text, "-") || w.text == "-" {
			continue
		}
		name, val, hasVal := strings.Cut(strings.TrimLeft(w.text, "-"), "=")
		if _, ok := table[name]; !ok && name != "h" && name != "help" {
			t.Errorf("%s: `%s` has no flag -%s", label, key, name)
			continue
		}
		if table[name] && !hasVal && i+1 < len(rest) {
			val = rest[i+1].text
			i++
		}
		switch name {
		case "kind":
			kind = key == "send" && (val == "info" || val == "event" || val == "response")
		case "last-n":
			lastN = true
		case "once":
			once = true
		case "timeout":
			timeout = true
		}
	}
	if kind {
		t.Errorf("%s: send must not use -kind info|event|response", label)
	}
	if key == "watch" && lastN && !once && !timeout {
		t.Errorf("%s: watch -last-n without -once or -timeout hangs as a live tail", label)
	}
}
