package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode/utf8"
)

// envFileKeys are the only variables an -env-file may set. Every other key in the file is
// ignored, so a file copied from elsewhere cannot change unrelated behavior.
var envFileKeys = map[string]bool{
	"MSGBUS_URL":   true,
	"MSGBUS_TOKEN": true,
	"MSGBUS_TEAM":  true,
	"MSGBUS_WS":    true,
	"MSGBUS_AGENT": true,
}

// maxEnvFileBytes bounds an env file: it holds a handful of short lines.
const maxEnvFileBytes = 64 * 1024

// bindEnvFileFlag registers -env-file on fs. The value is applied before the command parses
// its flags (applyEnvFile), so the flag only has to exist for the parser and for -h.
func bindEnvFileFlag(fs *flag.FlagSet) {
	fs.String("env-file", "", "Read MSGBUS_URL/TOKEN/TEAM/WS/AGENT from this KEY=VALUE file (no shell, no expansion; flags and the process environment win over it)")
}

// envFileArg returns the last -env-file value in args. It stops at "--", where a wrapped
// command begins. A missing value is an error.
func envFileArg(args []string) (string, bool, error) {
	var path string
	found := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			break
		}
		name := strings.TrimLeft(a, "-")
		if len(name) == len(a) || len(a)-len(name) > 2 {
			continue
		}
		key, val, hasVal := strings.Cut(name, "=")
		if key != "env-file" {
			continue
		}
		if !hasVal {
			if i+1 >= len(args) {
				return "", false, errors.New("-env-file needs a path")
			}
			i++
			val = args[i]
		}
		if val == "" {
			return "", false, errors.New("-env-file needs a path")
		}
		path, found = val, true
	}
	return path, found, nil
}

// parseEnvFile reads KEY=VALUE lines and returns the allowlisted keys. It is a plain line
// parser: blank lines and # comments are skipped, an optional leading `export ` is dropped,
// the line splits at the first `=`, matching single or double quotes around a value are
// removed, and an unquoted value ends at a whitespace-preceded `#`. Nothing is expanded or
// executed. Errors name the line number and never include the line, which may hold a token.
func parseEnvFile(r io.Reader) (map[string]string, error) {
	out := map[string]string{}
	sc := bufio.NewScanner(io.LimitReader(r, maxEnvFileBytes+1))
	sc.Buffer(make([]byte, 0, 4096), maxEnvFileBytes+1)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(strings.TrimRight(sc.Text(), "\r"))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if rest, ok := strings.CutPrefix(line, "export"); ok && rest != "" && (rest[0] == ' ' || rest[0] == '\t') {
			line = strings.TrimSpace(rest)
		}
		key, val, ok := strings.Cut(line, "=")
		key = strings.TrimSpace(key)
		if !ok || key == "" {
			return nil, fmt.Errorf("line %d: expected KEY=VALUE", n)
		}
		val, err := envFileValue(strings.TrimSpace(val))
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", n, err)
		}
		if envFileKeys[key] {
			out[key] = val
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func envFileValue(v string) (string, error) {
	if v != "" && (v[0] == '\'' || v[0] == '"') {
		if len(v) < 2 || v[len(v)-1] != v[0] {
			return "", errors.New("unterminated quote")
		}
		v = v[1 : len(v)-1]
	} else {
		for i := 1; i < len(v); i++ {
			if v[i] == '#' && (v[i-1] == ' ' || v[i-1] == '\t') {
				v = strings.TrimSpace(v[:i])
				break
			}
		}
	}
	for _, r := range v {
		if r < 0x20 || r == 0x7f || r == utf8.RuneError {
			return "", errors.New("value has a control or invalid character")
		}
	}
	return v, nil
}

// applyEnvFile loads the -env-file named in args, if any, into the process environment for
// every allowlisted key that is still unset or empty. Because the command then reads its
// defaults from the environment, the precedence is flag > process environment > env file >
// built-in default, and for the token -token > -token-file > environment > env file.
func applyEnvFile(args []string) error {
	path, found, err := envFileArg(args)
	if err != nil || !found {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("-env-file: %w", err)
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxEnvFileBytes+1))
	if err != nil {
		return fmt.Errorf("-env-file: %w", err)
	}
	if len(raw) > maxEnvFileBytes {
		return fmt.Errorf("-env-file %s: larger than %d bytes", path, maxEnvFileBytes)
	}
	vars, err := parseEnvFile(bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("-env-file %s: %w", path, err)
	}
	for k, v := range vars {
		if v == "" || os.Getenv(k) != "" {
			continue
		}
		if err := os.Setenv(k, v); err != nil {
			return fmt.Errorf("-env-file: %w", err)
		}
	}
	return nil
}

// runCommand applies -env-file, then runs the command.
func runCommand(ctx context.Context, fn func(context.Context, []string) error, args []string) error {
	if err := applyEnvFile(args); err != nil {
		return err
	}
	return fn(ctx, args)
}
