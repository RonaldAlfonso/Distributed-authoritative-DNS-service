// Package boundary_test checks the rules of ADR 0002 on the Go code, as tests/test_boundaries.py does on the Python code:
//
//   - P1 and P9: the packages of the portable core and the ports reach no network, disk, clock, randomness or process, start no
//     goroutine, and import no adapter.
//   - No library outside the standard library anywhere: a library that hides a distributed operation is forbidden by the course, and
//     the service needs none.
package boundary_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const module = "p18"

// The portable core (C1 to C8, with the operations of C7 in their own package) and the ports.
var core = []string{"dns", "canonical", "zone", "resolver", "node", "raft", "state", "store", "admin", "ops", "msg", "ports", "memfs"}

// Imports the core may not use. A prefix ending in "/" forbids the package and everything under it.
var forbidden = []string{
	"net", "net/", "os", "os/", "time", "math/rand", "math/rand/", "crypto/rand", "syscall", "io/fs", "io/ioutil",
	"sync", "sync/", "runtime", "unsafe", "log", "log/", "plugin", "p18/internal/golden",
}

var adapters = []string{"runtime", "transport", "config", "control", "dnsserver", "adminhttp", "fsstore", "obs", "faults"}

type file struct {
	path string
	ast  *ast.File
}

func parseDir(t *testing.T, dir string) []file {
	t.Helper()
	var out []file
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && path != dir && strings.HasPrefix(d.Name(), ".") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly|parser.ParseComments)
		if err != nil {
			return err
		}
		out = append(out, file{path, f})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func imports(f *ast.File) []string {
	var out []string
	for _, spec := range f.Imports {
		out = append(out, strings.Trim(spec.Path.Value, `"`))
	}
	return out
}

func isForbidden(path string) bool {
	for _, rule := range forbidden {
		if strings.HasSuffix(rule, "/") && strings.HasPrefix(path, rule) || path == rule {
			return true
		}
	}
	for _, a := range adapters {
		if path == module+"/internal/"+a || strings.HasPrefix(path, module+"/cmd/") {
			return true
		}
	}
	return false
}

func TestTheCoreReachesNothingOutside(t *testing.T) {
	for _, pkg := range core {
		for _, f := range parseDir(t, filepath.Join("internal", pkg)) {
			if strings.HasSuffix(f.path, "_test.go") {
				continue // tests may read the golden files
			}
			for _, path := range imports(f.ast) {
				if isForbidden(path) {
					t.Errorf("%s imports %q: the core and the ports take time, randomness, bytes and files as values (ADR 0002, P1)", f.path, path)
				}
			}
		}
	}
}

func TestTheCoreStartsNoGoroutine(t *testing.T) {
	for _, pkg := range core {
		dir := filepath.Join("internal", pkg)
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
				continue
			}
			path := filepath.Join(dir, e.Name())
			f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			ast.Inspect(f, func(n ast.Node) bool {
				if _, ok := n.(*ast.GoStmt); ok {
					t.Errorf("%s starts a goroutine: only the runtime runs the core (ADR 0002, P9)", path)
				}
				return true
			})
		}
	}
}

func TestOnlyTheStandardLibrary(t *testing.T) {
	data, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "require") {
		t.Errorf("go.mod requires a module: the service uses the standard library only")
	}
	for _, f := range parseDir(t, ".") {
		for _, path := range imports(f.ast) {
			first := strings.SplitN(path, "/", 2)[0]
			if strings.Contains(first, ".") {
				t.Errorf("%s imports %q, which is not in the standard library", f.path, path)
			}
		}
	}
}

func TestEveryPackageIsKnown(t *testing.T) {
	known := map[string]bool{"golden": true}
	for _, p := range append(append([]string{}, core...), adapters...) {
		known[p] = true
	}
	entries, err := os.ReadDir("internal")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.IsDir() && !known[e.Name()] {
			t.Errorf("internal/%s is neither core nor adapter: add it to one list of this test", e.Name())
		}
	}
}
