package compress_test

import (
	"os/exec"
	"runtime"
	"strings"
	"testing"
)

// TestStandardLibraryOnly checks that the package, tests included, depends
// on the standard library and this module alone. The engine packages are
// modules of their own and not part of it.
func TestStandardLibraryOnly(t *testing.T) {
	if runtime.GOOS == "js" || runtime.GOOS == "wasip1" {
		t.Skip("cannot run the go command")
	}
	goCmd, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go command")
	}
	const module = "github.com/djylb/compress"
	out, err := exec.CommandContext(t.Context(), goCmd, "list", "-deps", "-test", "-f", "{{if not .Standard}}{{if .Module}}{{.Module.Path}}{{else}}generated:{{.ImportPath}}{{end}}{{end}}", "./...").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	for line := range strings.Lines(string(out)) {
		path := strings.TrimSpace(line)
		if path != "" && path != module && path != "generated:"+module+".test" {
			t.Errorf("dependency outside the standard library: %s", path)
		}
	}
}
