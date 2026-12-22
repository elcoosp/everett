package world

import (
	"testing"
)

const sampleWorld = `
apiVersion: everett/v1
kind: World
metadata: shop
spec:
  vms:
    - id: web
      vcpu: 2
      mem_mb: 1024
      kernel: /var/lib/everett/kernels/vmlinuz
      boot_args: "console=ttyS0"
      nics:
        - id: eth0
          mac: "00:11:22:33:44:55"
          ip: 10.0.0.10
          net: lan
  networks:
    - id: lan
      cidr: 10.0.0.0/24
  disks:
    - id: root
      size: 20
  egress:
    mode: deny
`

func TestParseWorld(t *testing.T) {
	w, err := Parse([]byte(sampleWorld))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if w.Name != "shop" {
		t.Errorf("name = %q, want shop", w.Name)
	}
	if len(w.VMs) != 1 {
		t.Fatalf("expected 1 VM, got %d", len(w.VMs))
	}
	vm := w.VMs[0]
	if vm.ID != "web" {
		t.Errorf("vm id = %q, want web", vm.ID)
	}
	if vm.MemMB != 1024 {
		t.Errorf("vm mem_mb = %d, want 1024", vm.MemMB)
	}
	if len(vm.Nics) != 1 || vm.Nics[0].IP != "10.0.0.10" {
		t.Errorf("vm nics = %+v, want eth0 10.0.0.10", vm.Nics)
	}
	if len(w.Networks) != 1 || w.Networks[0].CIDR != "10.0.0.0/24" {
		t.Errorf("networks = %+v, want lan 10.0.0.0/24", w.Networks)
	}
	if len(w.Disks) != 1 || w.Disks[0].Size != 20 {
		t.Errorf("disks = %+v, want root 20", w.Disks)
	}
	if w.Egress.Mode != "deny" {
		t.Errorf("egress mode = %q, want deny", w.Egress.Mode)
	}
}

func TestParseDefaultsEgressDeny(t *testing.T) {
	data := []byte(`
apiVersion: everett/v1
kind: World
spec:
  vms: []
  egress: {}
`)
	w, err := Parse(data)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if w.Egress.Mode != "deny" {
		t.Errorf("default egress mode = %q, want deny", w.Egress.Mode)
	}
}

func TestParseRejectsWrongKind(t *testing.T) {
	_, err := Parse([]byte("apiVersion: v1\nkind: NotAWorld\nspec: {}\n"))
	if err == nil {
		t.Fatal("expected error for wrong kind")
	}
}
