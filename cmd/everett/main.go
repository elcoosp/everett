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
	"crypto/rand"
	"flag"
	"fmt"
	"os"
	"time"

	"everett/internal/cut"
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
	fs.Int("n", 1, "number of branches")
	_ = fs.Parse(args)
	rest := fs.Args()
	if len(rest) == 0 {
		fmt.Fprintln(os.Stderr, "usage: everett fork <world@cut> -n <count>")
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

func cmdRun(args []string, coord *cut.Coordinator) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	fs.String("matrix", "", "experiments matrix YAML")
	_ = fs.Parse(args)
	fmt.Println("everett run: not yet implemented (M5)")
	_ = coord
}

func cmdDiff(args []string, coord *cut.Coordinator) {
	fs := flag.NewFlagSet("diff", flag.ExitOnError)
	_ = fs.Parse(args)
	fmt.Println("everett diff: not yet implemented (M5)")
	_ = coord
}

func cmdRm(args []string, coord *cut.Coordinator) {
	fs := flag.NewFlagSet("rm", flag.ExitOnError)
	_ = fs.Parse(args)
	fmt.Println("everett rm: not yet implemented (M1)")
	_ = coord
}
