package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"netprobe/internal/config"
)

var version = "dev"

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, out, errOut io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(errOut, "usage: netprobe <check --config PATH | version>")
		return 2
	}
	switch args[0] {
	case "version":
		if len(args) != 1 {
			fmt.Fprintln(errOut, "version accepts no arguments")
			return 2
		}
		fmt.Fprintln(out, "netprobe", version)
		return 0
	case "check":
		flags := flag.NewFlagSet("check", flag.ContinueOnError)
		// Flag parsing can echo user-supplied values; keep errors bounded and private.
		flags.SetOutput(io.Discard)
		path := flags.String("config", "config.yaml", "configuration path")
		if err := flags.Parse(args[1:]); err != nil || flags.NArg() != 0 {
			fmt.Fprintln(errOut, "usage: netprobe check --config PATH")
			return 2
		}
		c, err := config.Load(*path)
		if err != nil {
			fmt.Fprintln(errOut, "configuration invalid:", err)
			return 1
		}
		fmt.Fprintf(out, "configuration valid: %d targets\n", len(c.Targets))
		return 0
	default:
		fmt.Fprintln(errOut, "unknown command; available commands: check, version")
		return 2
	}
}
