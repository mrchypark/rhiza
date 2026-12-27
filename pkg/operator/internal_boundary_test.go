package operator

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestOperatorHasNoInternalImports enforces that production operator files do
// not import github.com/mrchypark/rhiza/internal/* directly, keeping the
// operator decoupled behind public contract packages (pkg/operatorcontract,
// pkg/recovery, pkg/quepaxa, pkg/network) so it can live in an independent Go
// submodule.
func TestOperatorHasNoInternalImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Clean(name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range file.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("unquote import in %s: %v", name, err)
			}
			if strings.HasPrefix(path, "github.com/mrchypark/rhiza/internal/") {
				t.Errorf("%s imports internal package %q; route operator dependencies through pkg/operatorcontract", name, path)
			}
		}
	}
}
