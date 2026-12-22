// Package e2e holds end-to-end smoke tests for the everett CLI.
//
// These tests are headless: they build the CLI and exercise the paths that
// work without a KVM host or a bootable guest (world parsing and the
// file-backend image fork). Live Firecracker VM e2e is tracked separately
// and is blocked by docs/BUG-0001-lima-guest-ssh.md on Lima hosts.
package e2e

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// repoRoot returns the module root, derived from this file's location so the
// test works regardless of the working directory go test uses.
func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate e2e test file")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

// buildCLI builds the everett binary into a temporary directory and returns
// its path.
func buildCLI(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "everett")
	cmd := exec.Command("go", "build", "-o", bin, "./cmd/everett")
	cmd.Dir = repoRoot(t)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build everett: %v: %s", err, out)
	}
	return bin
}

// runCLI runs the everett binary with args and returns its combined output,
// failing the test on a non-zero exit.
func runCLI(t *testing.T, bin string, args ...string) string {
	t.Helper()
	cmd := exec.Command(bin, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("everett %v: %v: %s", args, err, out)
	}
	return string(out)
}

// TestCLIUpAndForkImage is a headless end-to-end smoke test of the CLI paths
// that work without a KVM host: `up` parses a world, and `fork --image`
// produces N independent siblings (disk + manifest) from a base image.
func TestCLIUpAndForkImage(t *testing.T) {
	bin := buildCLI(t)
	root := repoRoot(t)

	// up: parse the example world and report its shape.
	out := runCLI(t, bin, "up", "-f", filepath.Join(root, "examples", "shop.world.yaml"))
	if !strings.Contains(out, "5 VM") {
		t.Errorf("up output = %q, want it to report 5 VMs", out)
	}

	// fork --image: produce 3 siblings, each with a disk and a manifest.
	img := filepath.Join(t.TempDir(), "base.img")
	data := make([]byte, 3000000)
	for i := range data {
		data[i] = byte(i*31 + 7) // non-constant pattern; content is irrelevant to the file backend
	}
	if err := os.WriteFile(img, data, 0o644); err != nil {
		t.Fatalf("write base image: %v", err)
	}
	store := filepath.Join(t.TempDir(), "store")
	outDir := filepath.Join(t.TempDir(), "out")
	if out := runCLI(t, bin, "fork", "--image", img, "--store", store, "--out", outDir, "-n", "3"); !strings.Contains(out, "forked 3 siblings") {
		t.Errorf("fork output = %q, want it to report 3 siblings", out)
	}
	for i := 0; i < 3; i++ {
		name := filepath.Join(outDir, fmt.Sprintf("cut-%03d", i))
		if _, err := os.Stat(filepath.Join(name, "disk.img")); err != nil {
			t.Errorf("missing sibling disk for %s: %v", name, err)
		}
		if _, err := os.Stat(filepath.Join(name, "manifest.json")); err != nil {
			t.Errorf("missing sibling manifest for %s: %v", name, err)
		}
	}
}
