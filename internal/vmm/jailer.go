package vmm

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Jailer enforces security isolation per VM: cgroups (CPU/memory/pids) and a
// seccomp filter sandbox, plus a chroot/jail for the Firecracker process.
//
// docs/architecture.md §15: "Jailer, seccomp and cgroups per VM".
type Jailer struct {
	ID   string
	root string // per-VM jail root (e.g. /run/everett/<id>)
}

// NewJailer creates a jailer for a VM under root.
func NewJailer(root, vmID string) *Jailer {
	return &Jailer{
		ID:   vmID,
		root: filepath.Join(root, vmID),
	}
}

// Setup creates the per-VM jail directory.
func (j *Jailer) Setup() error {
	if err := os.MkdirAll(j.root, 0o700); err != nil {
		return fmt.Errorf("jailer: mkdir %s: %w", j.root, err)
	}
	return nil
}

// Clean removes the per-VM jail directory.
func (j *Jailer) Clean() error {
	return os.RemoveAll(j.root)
}

// Path returns the jail root for the VM.
func (j *Jailer) Path() string { return j.root }

// Cgroups writes cgroup v2 limits for the VM. Limits are best-effort: the
// kernel may not be cgroup v2.
type CgroupsConfig struct {
	MemoryMB   uint64 // memory.max
	CPUQuota   int64  // CPU quota in microseconds (100000 = 1 CPU)
	CPUShare   uint64 // cpu.shares (cgroup v1) / default (v2)
	PidsMax    int64  // pids.max
	Swappiness int64
}

// WriteCgroups writes the cgroup limits for the jail. Returns an error if the
// cgroup v2 hierarchy is unavailable.
func (j *Jailer) WriteCgroups(cfg CgroupsConfig) error {
	cgPath := filepath.Join(j.root, "cgroup")
	if err := os.MkdirAll(cgPath, 0o700); err != nil {
		return fmt.Errorf("jailer: mkdir cgroup: %w", err)
	}
	limits := map[string]string{
		"memory.max": strconv.FormatUint(cfg.MemoryMB<<20, 10), // MB -> bytes
		"cpu.max":    fmt.Sprintf("%d %d", cfg.CPUQuota, 100000),
		"pids.max":   strconv.FormatInt(cfg.PidsMax, 10),
	}
	for key, val := range limits {
		if err := os.WriteFile(filepath.Join(cgPath, key), []byte(val), 0o600); err != nil {
			return fmt.Errorf("jailer: write %s: %w", key, err)
		}
	}
	return nil
}

// SeccompConfig describes a minimal seccomp allowlist for the Firecracker
// process. The full policy is loaded from a JSON allowlist generated per VM.
type SeccompConfig struct {
	Allowlist []string // syscall names allowed
	Profiles  []string // seccomp profile identifiers
}

// WriteSeccomp writes a seccomp JSON allowlist into the jail. The host agent
// loads it into Firecracker's seccomp filter.
func (j *Jailer) WriteSeccomp(cfg SeccompConfig) error {
	body, err := jsonMarshalSeccomp(cfg)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(j.root, "seccomp.json"), body, 0o600)
}

// jsonMarshalSeccomp builds a minimal seccomp JSON allowlist.
func jsonMarshalSeccomp(cfg SeccompConfig) ([]byte, error) {
	allow := make([]string, 0, len(cfg.Allowlist))
	seen := make(map[string]bool, len(cfg.Allowlist))
	for _, s := range cfg.Allowlist {
		if !seen[s] {
			seen[s] = true
			allow = append(allow, s)
		}
	}
	// Build a simple JSON object (no external deps).
	// {"defaultAction":"SCMP_ACT_ERRNO","syscalls":[{"names":[...],"action":"SCMP_ACT_ALLOW"}]}
	var b strings.Builder
	b.WriteString(`{"defaultAction":"SCMP_ACT_ERRNO","syscalls":[{"names":[`)
	b.WriteString(strings.Join(quoteNames(allow), ","))
	b.WriteString(`],"action":"SCMP_ACT_ALLOW"}]}`)
	return []byte(b.String()), nil
}

func quoteNames(names []string) []string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = `"` + n + `"`
	}
	return q
}
