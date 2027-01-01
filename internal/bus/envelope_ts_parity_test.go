package bus

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// envelopeTSAllowlist lists Go Envelope json fields intentionally not required in
// web/src/types.ts Envelope. Keep empty unless a field is server-only; document
// each entry with why the Board does not need it.
var envelopeTSAllowlist = map[string]string{}

var tsEnvelopeRe = regexp.MustCompile(`interface\s+Envelope\s*\{([^}]+)\}`)
var jsonTagRe = regexp.MustCompile(`json:"([^",]+)`)
var tsPropRe = regexp.MustCompile(`(\w+)\??:`)

func TestEnvelopeTSParity(t *testing.T) {
	goFields := goEnvelopeJSONFields(t, "envelope.go")
	tsFields := tsEnvelopeFields(t, filepath.Join("..", "..", "web", "src", "types.ts"))

	// Every Go json field must be in TS or explicitly allowlisted.
	for _, f := range goFields {
		if _, ok := tsFields[f]; ok {
			continue
		}
		if _, allowed := envelopeTSAllowlist[f]; allowed {
			continue
		}
		t.Errorf("Go bus.Envelope json field %q missing in web/src/types.ts Envelope (add it or document in allowlist)", f)
	}

	// Every allowlist entry must actually exist in Go (no stale entries).
	for f := range envelopeTSAllowlist {
		found := false
		for _, gf := range goFields {
			if gf == f {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("allowlist entry %q no longer exists in Go Envelope; remove it", f)
		}
	}
}

func goEnvelopeJSONFields(t *testing.T, filename string) []string {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, filename, nil, parser.ParseComments)
	if err != nil {
		t.Fatalf("parse %s: %v", filename, err)
	}
	for _, decl := range f.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.TYPE {
			continue
		}
		for _, spec := range gen.Specs {
			ts, ok := spec.(*ast.TypeSpec)
			if !ok || ts.Name.Name != "Envelope" {
				continue
			}
			st, ok := ts.Type.(*ast.StructType)
			if !ok {
				t.Fatalf("Envelope is not a struct")
			}
			var fields []string
			for _, field := range st.Fields.List {
				if field.Tag == nil {
					continue
				}
				tag := strings.Trim(field.Tag.Value, "`")
				m := jsonTagRe.FindStringSubmatch(tag)
				if len(m) == 0 || m[1] == "-" {
					continue
				}
				fields = append(fields, m[1])
			}
			return fields
		}
	}
	t.Fatalf("type Envelope not found in %s", filename)
	return nil
}

func tsEnvelopeFields(t *testing.T, path string) map[string]bool {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	m := tsEnvelopeRe.FindStringSubmatch(string(data))
	if m == nil {
		t.Fatalf("interface Envelope not found in %s", path)
	}
	block := m[1]
	out := make(map[string]bool)
	for _, pm := range tsPropRe.FindAllStringSubmatch(block, -1) {
		out[pm[1]] = true
	}
	if len(out) == 0 {
		t.Fatalf("no fields found in Envelope block in %s", path)
	}
	return out
}
