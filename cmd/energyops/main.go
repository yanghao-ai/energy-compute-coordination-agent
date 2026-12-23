// Command energyops is the control-plane binary of the Energy-Compute
// Coordination Agent. It seals measured profiles, admits and binds a target
// Deployment, and runs one experiment group under an explicit grant.
//
// Every subcommand is read-only except fixed-load-live with -execute.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

var commands = []struct {
	name, summary string
	run           func([]string) error
}{
	{"fixed-load-profile-import", "seal a calibration export as a controller profile", fixedLoadBenchmarkImport},
	{"fixed-load-profile", "validate and print a sealed profile", fixedLoadProfile},
	{"fixed-load-admit", "check a load and replica count against the measured capacity", fixedLoadAdmission},
	{"fixed-load-bind", "bind a profile to the running Deployment (Kubernetes reads only)", fixedLoadBind},
	{"fixed-load-live", "validate one run; with -execute, send load and scale the target", fixedLoadLive},
	{"fixed-load-decide-meter", "compute one decision offline from Meter evidence", fixedLoadDecideMeter},
}

func usage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: energyops <command> [flags]\n\ncommands:")
	for _, c := range commands {
		_, _ = fmt.Fprintf(w, "  %-32s%s\n", c.name, c.summary)
	}
	_, _ = fmt.Fprintln(w, "\nrun energyops <command> -h for its flags")
}

func main() {
	if len(os.Args) < 2 {
		usage(os.Stderr)
		os.Exit(1)
	}
	name := os.Args[1]
	if name == "help" || name == "-h" || name == "--help" {
		usage(os.Stdout)
		return
	}
	for _, c := range commands {
		if c.name != name {
			continue
		}
		if err := c.run(os.Args[2:]); err != nil && !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintf(os.Stderr, "energyops %s: %v\n", name, err)
			os.Exit(1)
		}
		return
	}
	fmt.Fprintf(os.Stderr, "unknown command %q\n\n", name)
	usage(os.Stderr)
	os.Exit(1)
}
