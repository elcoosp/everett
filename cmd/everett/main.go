// Package main is the everett CLI entry point.
//
// Usage:
//
//	everett up -f shop.world.yaml
//	everett checkpoint shop --name pre-migration
//	everett fork shop@pre-migration -n 10
//	everett run 'shop/*' --matrix experiments.yaml
//	everett diff shop/17 shop/31
package main

import (
	"context"
	"crypto/rand"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"everett/internal/cut"
	"everett/internal/fork"
	"everett/internal/world"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: everett <command> [args]")
		fmt.Fprintln(os.Stderr, "commands: up, checkpoint, fork, run, diff, rm")
		os.Exit(2)
	}
	coord := cut.NewCoordinator()
	switch os.Args[1] {
	case "up":
		cmdUp(os.Args[2:], coord)
	case "checkpoint":
		cmdCheckpoint(os.Args[2:], coord)
	case "fork":
		cmdFork(os.Args[2:], coord)
	case "run":
		cmdRun(os.Args[2:], coord)
	case "diff":
		cmdDiff(os.Args[2:], coord)
	case "rm":
		cmdRm(os.Args[2:], coord)
	case "help", "-h", "--help":
		fmt.Println("everett - fork() for entire distributed systems")
		fmt.Println("commands: up, checkpoint, fork, run, diff, rm")
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", os.Args[1])
		os.Exit(2)
	}
}

func newRequestID() cut.RequestID {
	var id [16]byte
	_, _ = rand.Read(id[:])
	return cut.RequestID(id)
}

func deadline() time.Time {
	return time.Now().Add(30 * time.Second)
}

func cmdUp(args []string, coord *cut.Coordinator) {
	fs := flag.NewFlagSet("up", flag.ExitOnError)
	fs.String("f", "", "world YAML file")
	_ = fs.Parse(args)
	worldPath := fs.Lookup("f").Value.String()
	if worldPath == "" {
		fmt.Fprintln(os.Stderr, "usage: everett up -f <world.yaml>")
		os.Exit(2)
	}
	w, err := world.ParseFile(worldPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "everett up: %v\n", err)
		os.Exit(1)
	}
	_ = coord
	fmt.Printf("everett up: world %q created with %d VM(s), %d net(s), %d disk(s), egress=%s\n",
		w.Name, len(w.VMs), len(w.Networks), len(w.Disks), w.Egress.Mode)
}

func cmdCheckpoint(args []string, coord *cut.Coordinator) {
	fs := flag.NewFlagSet("checkpoint", flag.ExitOnError)
	fs.String("name", "", "cut name")
	_ = fs.Parse(args)
	rest := fs.Args()
	if len(rest) == 0 {
		fmt.Fprintln(os.Stderr, "usage: everett checkpoint <world> --name <name>")
		os.Exit(2)
	}
	world := rest[0]
	name := "auto"
	for i, a := range rest {
		if a == "--name" && i+1 < len(rest) {
			name = rest[i+1]
		}
	}
	req := cut.CutRequest{
		ID:       newRequestID(),
		Op:       cut.CutOpCheckpoint,
		WorldID:  world,
		Name:     name,
		Deadline: deadline(),
	}
	res := coord.Submit(req)
	fmt.Printf("checkpoint %s: submitted id=%s phase=%s (M1)\n", name, res.CutID, res.Phase)
	// With no host acks yet the cut stalls at PREPARE; M2 wires HostAck from
	// host agents so the cut reaches COMMIT.
}

func cmdFork(args []string, coord *cut.Coordinator) {
	fs := flag.NewFlagSet("fork", flag.ExitOnError)
	n := fs.Int("n", 1, "number of branches")
	image := fs.String("image", "", "fork a base disk image into file-backend siblings (instead of world@cut)")
	storeDir := fs.String("store", "", "chunk store directory (with --image)")
	out := fs.String("out", "", "output directory for sibling disks/manifests (with --image)")
	chunk := fs.Uint64("chunk", 2<<20, "chunk size in bytes (with --image)")
	run := fs.Bool("run", false, "launch siblings in VMs and run --cmd (with --image)")
	kernel := fs.String("kernel", "", "kernel image (with --run)")
	cpu := fs.Int("cpu", 2, "vCPUs per sibling (with --run)")
	mem := fs.Int("mem", 1024, "MiB per sibling (with --run)")
	cid := fs.Uint("cid", 2, "host vsock CID (with --run)")
	guestdPort := fs.Uint("guestd-port", 1024, "guestd vsock port (with --run)")
	socketDir := fs.String("socket-dir", "", "Firecracker socket dir (with --run; default <out>/vms)")
	udsTpl := fs.String("uds-template", "", "dial guestd at fmt.Sprintf(template, siblingID) instead of vsock (with --run)")
	cmdStr := fs.String("cmd", "true", "command to run per sibling (with --run)")
	timeoutMS := fs.Int64("timeout-ms", 30000, "per-command timeout in ms (with --run)")
	keep := fs.Bool("keep", false, "leave siblings running after --run")
	_ = fs.Parse(args)
	rest := fs.Args()

	if *image != "" {
		if *storeDir == "" || *out == "" {
			fmt.Fprintln(os.Stderr, "error: --image requires --store and --out")
			os.Exit(2)
		}
		if len(rest) > 0 {
			fmt.Fprintln(os.Stderr, "error: --image does not take a world@cut argument")
			os.Exit(2)
		}
		if *run && *kernel == "" {
			fmt.Fprintln(os.Stderr, "error: --run requires --kernel")
			os.Exit(2)
		}
		sibs, err := forkFromImage(context.Background(), *image, *storeDir, *out, *chunk, *n)
		if err != nil {
			fmt.Fprintf(os.Stderr, "everett fork: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("forked %d siblings from %s (%d bytes, base %s):\n", len(sibs), *image, sibs[0].Manifest.LogicalSize, sibs[0].Manifest.Base)
		for _, s := range sibs {
			fmt.Printf("  %s disk=%s manifest=%s\n", s.ID, s.DiskPath, s.ManifestPath)
		}
		if *run {
			dir := *socketDir
			if dir == "" {
				dir = filepath.Join(*out, "vms")
			}
			cfg := runConfig{
				kernel:      *kernel,
				cpu:         *cpu,
				mem:         *mem,
				cid:         uint32(*cid),
				guestdPort:  uint32(*guestdPort),
				socketDir:   dir,
				udsTemplate: *udsTpl,
				cmd:         *cmdStr,
				timeoutMS:   *timeoutMS,
				keep:        *keep,
			}
			if err := runSiblings(context.Background(), sibs, cfg); err != nil {
				fmt.Fprintf(os.Stderr, "everett fork --run: %v\n", err)
				os.Exit(1)
			}
		}
		return
	}

	if len(rest) == 0 {
		fmt.Fprintln(os.Stderr, "usage: everett fork <world@cut> -n <count>")
		fmt.Fprintln(os.Stderr, "       everett fork --image <disk.img> --store <dir> --out <dir> -n <count> [--chunk <bytes>]")
		fmt.Fprintln(os.Stderr, "       everett fork --image <disk.img> --store <dir> --out <dir> -n <count> --run --kernel <k> --cmd <cmd>")
		os.Exit(2)
	}
	parent := rest[0]
	req := cut.CutRequest{
		ID:       newRequestID(),
		Op:       cut.CutOpFork,
		WorldID:  parent,
		Parent:   parent,
		Deadline: deadline(),
	}
	res := coord.Submit(req)
	fmt.Printf("fork %s: submitted id=%s phase=%s (M1)\n", parent, res.CutID, res.Phase)
}

// forkFromImage builds a cut manifest from image, then forks N file-backend
// siblings (own disk image + manifest v1) into out.
func forkFromImage(ctx context.Context, image, storeDir, out string, chunk uint64, n int) ([]*fork.Sibling, error) {
	store, err := fork.NewFileStore(storeDir)
	if err != nil {
		return nil, err
	}
	man, err := fork.BuildManifest(ctx, store, image, chunk)
	if err != nil {
		return nil, fmt.Errorf("build manifest: %w", err)
	}
	sibs, err := fork.Fork(ctx, fork.Options{Base: man, Store: store, Count: n, Dir: out, BaseID: "cut"})
	if err != nil {
		return nil, err
	}
	return sibs, nil
}

type runConfig struct {
	kernel      string
	cpu         int
	mem         int
	cid         uint32
	guestdPort  uint32
	socketDir   string
	udsTemplate string
	cmd         string
	timeoutMS   int64
	keep        bool
}

// runSiblings launches each sibling in a VM, runs cmd, and either stops them
// or leaves them running (--keep). Hardware e2e is blocked by BUG-0001; the
// launcher/orchestration logic is covered by internal/fork tests with fakes.
func runSiblings(ctx context.Context, sibs []*fork.Sibling, cfg runConfig) error {
	if err := os.MkdirAll(cfg.socketDir, 0o700); err != nil {
		return err
	}
	l := fork.NewVMLauncher(fork.LaunchConfig{
		VCPU:        uint32(cfg.cpu),
		MemMB:       uint32(cfg.mem),
		Kernel:      cfg.kernel,
		BootArgs:    "console=ttyS0",
		GuestCID:    cfg.cid,
		GuestdPort:  cfg.guestdPort,
		SocketDir:   cfg.socketDir,
		UDSTemplate: cfg.udsTemplate,
	})
	argv := strings.Fields(cfg.cmd)
	outputs := make(map[string]string, len(sibs))
	w := fork.WorkloadFunc(func(ctx context.Context, a fork.Agent, s *fork.Sibling) error {
		res, err := a.Exec(ctx, argv, nil, cfg.timeoutMS)
		if err != nil {
			return err
		}
		if res.ExitCode != 0 {
			return fmt.Errorf("%s: exit %d: %s", s.ID, res.ExitCode, res.Stderr)
		}
		outputs[s.ID] = res.Stdout
		return nil
	})
	running, err := fork.Run(ctx, sibs, l, w)
	if err != nil {
		return err
	}
	for _, r := range running {
		fmt.Printf("  %s ok pid=%d stdout=%q", r.Sibling.ID, r.Health.PID, outputs[r.Sibling.ID])
		if r.Health.UptimeNS > 0 {
			fmt.Printf(" uptime_ns=%d", r.Health.UptimeNS)
		}
		fmt.Println()
	}
	if cfg.keep {
		fmt.Println("siblings left running")
		return nil
	}
	return fork.Stop(ctx, running, l)
}

func cmdRun(args []string, coord *cut.Coordinator) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	fs.String("matrix", "", "experiments matrix YAML")
	_ = fs.Parse(args)
	fmt.Println("everett run: not yet implemented (M5)")
	_ = coord
}

func cmdDiff(args []string, coord *cut.Coordinator) {
	fs := flag.NewFlagSet("diff", flag.ExitOnError)
	fs.String("name", "", "diff name")
	_ = fs.Parse(args)
	rest := fs.Args()
	if len(rest) < 2 {
		fmt.Fprintln(os.Stderr, "usage: everett diff <cut-a> <cut-b> [--name <name>]")
		os.Exit(2)
	}
	a, b := rest[0], rest[1]
	fmt.Printf("everett diff: comparing %q vs %q (M5)\n", a, b)
	_ = coord
}

func cmdRm(args []string, coord *cut.Coordinator) {
	fs := flag.NewFlagSet("rm", flag.ExitOnError)
	_ = fs.Parse(args)
	rest := fs.Args()
	if len(rest) == 0 {
		fmt.Fprintln(os.Stderr, "usage: everett rm <world|cut>")
		os.Exit(2)
	}
	target := rest[0]
	fmt.Printf("everett rm: removing %q (M1)\n", target)
	_ = coord
}
