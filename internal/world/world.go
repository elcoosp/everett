// Package world parses and loads world configuration YAML into cut.World
// objects. A world is a set of VMs + private L2 networks + disks + egress
// policy (docs/architecture.md §2).
package world

import (
	"fmt"
	"os"

	"everett/internal/cut"
	"gopkg.in/yaml.v3"
)

// file is the on-disk YAML representation of a world.
type file struct {
	APIVersion string   `yaml:"apiVersion"`
	Kind       string   `yaml:"kind"`
	Name       string   `yaml:"metadata"`
	Spec       fileSpec `yaml:"spec"`
}

type fileSpec struct {
	VMs      []vmSpec   `yaml:"vms"`
	Networks []netSpec  `yaml:"networks"`
	Disks    []diskSpec `yaml:"disks"`
	Egress   egressSpec `yaml:"egress"`
}

type vmSpec struct {
	ID       string      `yaml:"id"`
	VCPU     uint32      `yaml:"vcpu"`
	MemMB    uint32      `yaml:"mem_mb"`
	Kernel   string      `yaml:"kernel"`
	BootArgs string      `yaml:"boot_args,omitempty"`
	Drives   []driveSpec `yaml:"drives,omitempty"`
	Nics     []nicSpec   `yaml:"nics,omitempty"`
}

type driveSpec struct {
	ID     string `yaml:"id"`
	Image  string `yaml:"image"`
	SizeGB uint64 `yaml:"size_gb"`
}

type nicSpec struct {
	ID  string `yaml:"id"`
	MAC string `yaml:"mac"`
	IP  string `yaml:"ip"`
	Net string `yaml:"net"`
}

type netSpec struct {
	ID   string `yaml:"id"`
	CIDR string `yaml:"cidr"`
}

type diskSpec struct {
	ID   string `yaml:"id"`
	Size uint64 `yaml:"size"`
}

type egressSpec struct {
	Mode string `yaml:"mode"`
}

// Parse parses world YAML into a cut.World.
func Parse(data []byte) (*cut.World, error) {
	var f file
	if err := yaml.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("world: parse yaml: %w", err)
	}
	if f.Kind != "World" {
		return nil, fmt.Errorf("world: unexpected kind %q (want World)", f.Kind)
	}
	if f.Spec.Egress.Mode == "" {
		f.Spec.Egress.Mode = "deny"
	}
	w := &cut.World{
		ID:   "world-" + f.Name,
		Name: f.Name,
	}
	vmIDs := make(map[string]bool)
	for _, v := range f.Spec.VMs {
		if v.ID == "" {
			return nil, fmt.Errorf("world: vm missing id")
		}
		if vmIDs[v.ID] {
			return nil, fmt.Errorf("world: duplicate vm id %q", v.ID)
		}
		vmIDs[v.ID] = true
		vm := cut.VMConfig{
			ID:       v.ID,
			VCPU:     v.VCPU,
			MemMB:    v.MemMB,
			Kernel:   v.Kernel,
			BootArgs: v.BootArgs,
		}
		for _, d := range v.Drives {
			vm.Drives = append(vm.Drives, cut.DriveConfig{ID: d.ID, Image: d.Image, SizeGB: d.SizeGB})
		}
		for _, n := range v.Nics {
			vm.Nics = append(vm.Nics, cut.NicConfig{ID: n.ID, MAC: parseMAC(n.MAC), IP: parseIP(n.IP), Net: n.Net})
		}
		w.VMs = append(w.VMs, vm)
	}
	netIDs := make(map[string]bool)
	for _, n := range f.Spec.Networks {
		if n.ID == "" {
			return nil, fmt.Errorf("world: network missing id")
		}
		if netIDs[n.ID] {
			return nil, fmt.Errorf("world: duplicate network id %q", n.ID)
		}
		netIDs[n.ID] = true
		w.Networks = append(w.Networks, cut.NetConfig{ID: n.ID, CIDR: n.CIDR})
	}
	diskIDs := make(map[string]bool)
	for _, d := range f.Spec.Disks {
		if d.ID == "" {
			return nil, fmt.Errorf("world: disk missing id")
		}
		if diskIDs[d.ID] {
			return nil, fmt.Errorf("world: duplicate disk id %q", d.ID)
		}
		diskIDs[d.ID] = true
		w.Disks = append(w.Disks, cut.DiskConfig{ID: d.ID, Size: d.Size})
	}
	w.Egress = cut.EgressPolicy{Mode: f.Spec.Egress.Mode}
	return w, nil
}

// ParseFile parses a world file from disk.
func ParseFile(path string) (*cut.World, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("world: read %s: %w", path, err)
	}
	return Parse(data)
}

func parseMAC(s string) string { return s }
func parseIP(s string) string  { return s }
