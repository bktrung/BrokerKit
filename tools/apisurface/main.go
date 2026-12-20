// Command apisurface checks the two symbol arrays in a public API fixture.
// The symbols array lists documented symbols expected in the package. The
// documented-not-built array records documented gaps allowed to be absent;
// those entries are neither missing nor stale, but fail once exported so they
// can move into symbols.
package main

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
)

func main() {
	fixturePath := "testdata/public-api.json"
	packageName := "brokerkit"
	for i, arg := range os.Args {
		if arg == "-fixture" && i+1 < len(os.Args) {
			fixturePath = os.Args[i+1]
		}
		if arg == "-package" && i+1 < len(os.Args) {
			packageName = os.Args[i+1]
		}
	}

	repoRoot, err := os.Getwd()
	if err != nil {
		fail("%v", err)
	}
	if _, err := os.Stat(filepath.Join(repoRoot, "go.mod")); err != nil {
		fail("run this from the repo root (expected go.mod at %s): %v", repoRoot, err)
	}

	actual, err := extractSurface(repoRoot, packageName)
	if err != nil {
		fail("extract package %s surface: %v", packageName, err)
	}

	if !filepath.IsAbs(fixturePath) {
		fixturePath = filepath.Join(repoRoot, fixturePath)
	}
	fixturePackage, declared, documentedNotBuilt, err := loadFixture(fixturePath)
	if err != nil {
		fail("load %s: %v", fixturePath, err)
	}
	if fixturePackage != "" && fixturePackage != packageName {
		fail("fixture %s declares package %q, requested %q", fixturePath, fixturePackage, packageName)
	}

	missingFromFixture, staleFixture, closedGaps := surfaceDifferences(actual, declared, documentedNotBuilt)
	if len(missingFromFixture) > 0 {
		fmt.Fprintf(os.Stderr, "apisurface: package %s exports symbols missing from the fixture:\n", packageName)
		for _, s := range missingFromFixture {
			fmt.Fprintf(os.Stderr, "  %s\n", s)
		}
	}
	if len(staleFixture) > 0 {
		fmt.Fprintf(os.Stderr, "apisurface: fixture for package %s declares symbols not exported by the package:\n", packageName)
		for _, s := range staleFixture {
			fmt.Fprintf(os.Stderr, "  %s\n", s)
		}
	}
	if len(closedGaps) > 0 {
		fmt.Fprintf(os.Stderr, "apisurface: package %s exported documented-not-built symbols; move them to symbols:\n", packageName)
		for _, s := range closedGaps {
			fmt.Fprintf(os.Stderr, "  %s\n", s)
		}
	}
	if len(missingFromFixture) > 0 || len(staleFixture) > 0 || len(closedGaps) > 0 {
		fmt.Fprintf(os.Stderr, "apisurface: update the fixture for package %s and rerun the fixture checks\n", packageName)
		os.Exit(1)
	}

	fmt.Printf("apisurface: package %s %d exported symbols are all declared in %s\n", packageName, len(actual), fixturePath)
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "apisurface: "+format+"\n", args...)
	os.Exit(1)
}

type publicAPIFixture struct {
	Package            string   `json:"package"`
	Symbols            []string `json:"symbols"`
	DocumentedNotBuilt []string `json:"documented-not-built"`
}

func loadFixture(path string) (string, []string, []string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", nil, nil, err
	}
	var fixture publicAPIFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		return "", nil, nil, err
	}
	return fixture.Package, fixture.Symbols, fixture.DocumentedNotBuilt, nil
}

func surfaceDifferences(actual, declared, documentedNotBuilt []string) (missingFromFixture, staleFixture, closedGaps []string) {
	actualSet := make(map[string]bool, len(actual))
	for _, symbol := range actual {
		actualSet[symbol] = true
	}
	declaredSet := make(map[string]bool, len(declared))
	for _, symbol := range declared {
		declaredSet[symbol] = true
	}
	documentedNotBuiltSet := make(map[string]bool, len(documentedNotBuilt))
	for _, symbol := range documentedNotBuilt {
		documentedNotBuiltSet[symbol] = true
	}
	for symbol := range actualSet {
		if documentedNotBuiltSet[symbol] {
			closedGaps = append(closedGaps, symbol)
		} else if !declaredSet[symbol] {
			missingFromFixture = append(missingFromFixture, symbol)
		}
	}
	for symbol := range declaredSet {
		if !actualSet[symbol] && !documentedNotBuiltSet[symbol] {
			staleFixture = append(staleFixture, symbol)
		}
	}
	sort.Strings(missingFromFixture)
	sort.Strings(staleFixture)
	sort.Strings(closedGaps)
	return missingFromFixture, staleFixture, closedGaps
}

func extractSurface(moduleDir, pkg string) ([]string, error) {
	fset := token.NewFileSet()
	packageDir := moduleDir
	if candidate := filepath.Join(moduleDir, pkg); isDirectory(candidate) {
		packageDir = candidate
	}
	entries, err := os.ReadDir(packageDir)
	if err != nil {
		return nil, err
	}
	pkgs := make(map[string]*ast.Package)
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".go" || isTestFile(entry.Name()) {
			continue
		}
		filename := filepath.Join(packageDir, entry.Name())
		file, err := parser.ParseFile(fset, filename, nil, 0)
		if err != nil {
			return nil, err
		}
		name := file.Name.Name
		p := pkgs[name]
		if p == nil {
			p = &ast.Package{Name: name, Files: make(map[string]*ast.File)}
			pkgs[name] = p
		}
		p.Files[filename] = file
	}

	p, ok := pkgs[pkg]
	if !ok {
		return nil, fmt.Errorf("no package %q found under %s", pkg, packageDir)
	}

	seen := map[string]bool{}
	add := func(name string) {
		if name != "" && ast.IsExported(name) {
			seen[name] = true
		}
	}
	for _, f := range p.Files {
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil || len(d.Recv.List) == 0 {
					add(d.Name.Name)
					continue
				}
				recv := d.Recv.List[0].Type
				if star, ok := recv.(*ast.StarExpr); ok {
					recv = star.X
				}
				if id, ok := recv.(*ast.Ident); ok && ast.IsExported(id.Name) && ast.IsExported(d.Name.Name) {
					add(id.Name + "." + d.Name.Name)
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						add(s.Name.Name)
					case *ast.ValueSpec:
						for _, n := range s.Names {
							add(n.Name)
						}
					}
				}
			}
		}
	}

	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	sort.Strings(out)
	return out, nil
}

func isDirectory(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func isTestFile(name string) bool {
	return len(name) > len("_test.go") && name[len(name)-len("_test.go"):] == "_test.go"
}
