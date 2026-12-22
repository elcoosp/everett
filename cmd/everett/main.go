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
	"flag"
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: everett <command> [args]")
		fmt.Fprintln(os.Stderr, "commands: up, checkpoint, fork, run, diff, rm")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "up":
		cmdUp(os.Args[2:])
	case "checkpoint":
		cmdCheckpoint(os.Args[2:])
	case "fork":
		cmdFork(os.Args[2:])
	case "run":
		cmdRun(os.Args[2:])
	case "diff":
		cmdDiff(os.Args[2:])
	case "rm":
		cmdRm(os.Args[2:])
	case "help", "-h", "--help":
		fmt.Println("everett - fork() for entire distributed systems")
		fmt.Println("commands: up, checkpoint, fork, run, diff, rm")
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", os.Args[1])
		os.Exit(2)
	}
}

func cmdUp(args []string) {
	fs := flag.NewFlagSet("up", flag.ExitOnError)
	fs.String("f", "", "world YAML file")
	_ = fs.Parse(args)
	fmt.Println("everett up: not yet implemented (M1)")
}

func cmdCheckpoint(args []string) {
	fs := flag.NewFlagSet("checkpoint", flag.ExitOnError)
	fs.String("name", "", "cut name")
	_ = fs.Parse(args)
	fmt.Println("everett checkpoint: not yet implemented (M1)")
}

func cmdFork(args []string) {
	fs := flag.NewFlagSet("fork", flag.ExitOnError)
	fs.Int("n", 1, "number of branches")
	_ = fs.Parse(args)
	fmt.Println("everett fork: not yet implemented (M1)")
}

func cmdRun(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	fs.String("matrix", "", "experiments matrix YAML")
	_ = fs.Parse(args)
	fmt.Println("everett run: not yet implemented (M1)")
}

func cmdDiff(args []string) {
	fs := flag.NewFlagSet("diff", flag.ExitOnError)
	_ = fs.Parse(args)
	fmt.Println("everett diff: not yet implemented (M1)")
}

func cmdRm(args []string) {
	fs := flag.NewFlagSet("rm", flag.ExitOnError)
	_ = fs.Parse(args)
	fmt.Println("everett rm: not yet implemented (M1)")
}
