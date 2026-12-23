// Command cpca-observe consumes Meter evidence without raw metrics or Kubernetes access.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/client"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("cpca-observe", flag.ContinueOnError)
	endpoint := flags.String("meter-url", "", "Meter origin, not a DCGM/vLLM endpoint")
	meterID := flags.String("meter-id", "", "Expected Meter identity")
	scope := flags.String("scope", "", "Expected measurement scope")
	node := flags.String("node", "", "Expected node")
	session := flags.String("session", "", "Optional pinned Meter session")
	runID := flags.String("run", "", "Optional expected measurement run")
	durable := flags.Bool("require-durable", false, "Reject observations not committed to Meter's evidence journal")
	maxAge := flags.Duration("max-age", 10*time.Second, "Maximum acquisition age")
	maxSkew := flags.Duration("max-read-skew", 5*time.Second, "Maximum acquisition span")
	maxStall := flags.Duration("max-counter-stall", 0, "Require a counter advance observed within this interval; zero disables")
	engine := flags.Bool("require-engine-identity", false, "Reject observations without a pinned engine identity")
	timeout := flags.Duration("timeout", 10*time.Second, "Meter request timeout")
	cycleOnly := flags.Bool("cycle", false, "Read the automatic collector's durable cycle, without a new sensor scrape")
	beginPath := flags.String("begin-cycle", "", "Saved automatic cycle boundary for a Meter-only measurement window")
	windowPath := flags.String("window-config", "", "Frozen plan, model, workload, SLO and load-query JSON")
	experimentID := flags.String("experiment-id", "", "Optional formal-result label; grants no control authority")
	profileRow := flags.String("profile-row", "", "Optional measured-profile row ID; not a legacy exact-J/token profile")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments")
	}
	if (*beginPath == "") != (*windowPath == "") ||
		*cycleOnly && *beginPath != "" || *experimentID != "" && *profileRow != "" ||
		(*experimentID != "" || *profileRow != "") && *beginPath == "" {
		return fmt.Errorf("select snapshot, cycle, or paired begin-cycle/window-config; formal/profile labels require a window")
	}
	limits := contract.Limits{
		MeterID: *meterID, SessionID: *session, RunID: *runID, RequireDurable: *durable,
		ScopeID: *scope, Node: *node, MaxAge: *maxAge, MaxReadSkew: *maxSkew,
		MaxCounterStall: *maxStall, RequireEngineIdentity: *engine}
	reader, err := client.New(client.Config{URL: *endpoint, Token: os.Getenv("CPCA_METER_TOKEN"),
		Timeout: *timeout, Limits: limits})
	if err != nil {
		return err
	}
	if *cycleOnly {
		cycle, err := reader.ObserveCycle(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(cycle)
	}
	if *beginPath != "" {
		var begin contract.Cycle
		var options client.WindowOptions
		if err := readJSON(*beginPath, &begin); err != nil {
			return err
		}
		if err := readJSON(*windowPath, &options); err != nil {
			return err
		}
		window, err := reader.CollectWindow(ctx, begin, options)
		if err != nil {
			return err
		}
		var output any = window
		if *experimentID != "" {
			output, err = contract.SummarizeFormal(*experimentID, window, time.Now(), limits)
		} else if *profileRow != "" {
			output, err = contract.NewProfile([]contract.ProfileRow{{ID: *profileRow, Window: window}}, limits)
		}
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(output)
	}
	snapshot, err := reader.Observe(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(snapshot)
}

func readJSON(path string, value any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close() //nolint:errcheck
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() > 4<<20 {
		return fmt.Errorf("measurement JSON exceeds size limit")
	}
	decoder := json.NewDecoder(io.LimitReader(file, 4<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("oversized or trailing JSON")
	}
	return nil
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
