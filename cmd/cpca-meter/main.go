// Command cpca-meter runs the isolated CPCA extension of Aitra Meter.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	meter "github.com/aitra-ai/energy-compute-coordination-agent/internal/meter"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/aggregation"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
	measurementv1 "github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/proto/measurement/v1"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/sources"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/workload"
)

type config struct {
	MeterID                string             `json:"meterID"`
	ScopeID                string             `json:"scopeID"`
	Node                   string             `json:"node"`
	Mode                   string             `json:"mode"`
	GPUUUIDs               []string           `json:"gpuUUIDs"`
	MaxReadSkewSeconds     int                `json:"maxReadSkewSeconds"`
	DCGMEndpoint           string             `json:"dcgmEndpoint"`
	Namespace              string             `json:"namespace"`
	Selector               string             `json:"selector"`
	Container              string             `json:"container"`
	Checkpoint             string             `json:"checkpoint"`
	InferencePort          int                `json:"inferencePort"`
	Kubeconfig             string             `json:"kubeconfig,omitempty"`
	Context                string             `json:"context,omitempty"`
	RunID                  string             `json:"runID,omitempty"`
	EvidencePath           string             `json:"evidencePath,omitempty"`
	HelperSHA256           string             `json:"helperSHA256,omitempty"`
	MaxCounterStallSeconds int                `json:"maxCounterStallSeconds,omitempty"`
	SkipTransitioning      bool               `json:"skipTransitioning,omitempty"`
	EnergyProvider         string             `json:"energyProvider,omitempty"`
	EnergyConfig           map[string]string  `json:"energyConfig,omitempty"`
	InferenceProvider      string             `json:"inferenceProvider,omitempty"`
	InferenceConfig        map[string]string  `json:"inferenceConfig,omitempty"`
	Aggregator             *aggregatorConfig  `json:"aggregator,omitempty"`
	Aggregation            *aggregationConfig `json:"aggregation,omitempty"`
	Automatic              *automaticConfig   `json:"automatic,omitempty"`
}

type aggregationConfig struct {
	MetricsAddr           string  `json:"metricsAddr"`
	GRPCAddr              string  `json:"grpcAddr,omitempty"`
	Cluster               string  `json:"cluster,omitempty"`
	SQLitePath            string  `json:"sqlitePath,omitempty"`
	ElectricityCostPerKWh float64 `json:"electricityCostPerKWh,omitempty"`
	GridGCO2PerKWh        float64 `json:"gridGCO2PerKWh,omitempty"`
	WindowSeconds         int     `json:"windowSeconds,omitempty"`
}

type aggregatorConfig struct {
	Address       string `json:"address"`
	WindowSeconds int    `json:"windowSeconds,omitempty"`
	TLS           bool   `json:"tls,omitempty"`
}

type automaticConfig struct {
	Binding               contract.Binding          `json:"binding"`
	DrainDirectory        string                    `json:"drainDirectory"`
	GatewayListen         string                    `json:"gatewayListen"`
	PollMilliseconds      int                       `json:"pollMilliseconds"`
	ExitTimeoutSeconds    int                       `json:"exitTimeoutSeconds"`
	RequestTimeoutSeconds int                       `json:"requestTimeoutSeconds"`
	ResidencyBounds       *contract.ResidencyBounds `json:"residencyBounds,omitempty"`
}

func load(path string) (config, error) {
	var cfg config
	file, err := os.Open(path)
	if err != nil {
		return cfg, err
	}
	defer file.Close() //nolint:errcheck
	decoder := json.NewDecoder(io.LimitReader(file, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return cfg, err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return cfg, fmt.Errorf("trailing configuration")
	}
	if cfg.MeterID == "" || cfg.ScopeID == "" || cfg.Node == "" || len(cfg.GPUUUIDs) == 0 ||
		cfg.MaxReadSkewSeconds <= 0 || cfg.MaxReadSkewSeconds > 60 || cfg.DCGMEndpoint == "" ||
		cfg.Namespace == "" || cfg.Selector == "" || cfg.Container == "" || cfg.Checkpoint == "" ||
		cfg.InferencePort < 1 || cfg.InferencePort > 65535 ||
		cfg.Mode != "single-endpoint" && cfg.Mode != "per-model" ||
		cfg.Context != "" && cfg.Kubeconfig == "" {
		return cfg, fmt.Errorf("explicit Meter scope and discovery configuration are required")
	}
	if cfg.MaxCounterStallSeconds < 0 || cfg.MaxCounterStallSeconds > 3600 {
		return cfg, fmt.Errorf("maxCounterStallSeconds must be between 0 (disabled) and 3600")
	}
	if cfg.Aggregator != nil {
		if cfg.Aggregator.Address == "" {
			return cfg, fmt.Errorf("aggregator.address is required when aggregator is configured")
		}
		if cfg.Aggregator.WindowSeconds < 0 || cfg.Aggregator.WindowSeconds > 3600 {
			return cfg, fmt.Errorf("aggregator.windowSeconds must be between 0 (default 30s) and 3600")
		}
	}
	if cfg.Aggregation != nil {
		if cfg.Aggregation.MetricsAddr == "" {
			return cfg, fmt.Errorf("aggregation.metricsAddr is required when built-in aggregation is configured")
		}
		if _, _, err := net.SplitHostPort(cfg.Aggregation.MetricsAddr); err != nil {
			return cfg, fmt.Errorf("invalid aggregation.metricsAddr: %w", err)
		}
		if cfg.Aggregation.GRPCAddr != "" {
			if _, _, err := net.SplitHostPort(cfg.Aggregation.GRPCAddr); err != nil {
				return cfg, fmt.Errorf("invalid aggregation.grpcAddr: %w", err)
			}
		}
		if cfg.Aggregation.WindowSeconds < 0 || cfg.Aggregation.WindowSeconds > 3600 {
			return cfg, fmt.Errorf("aggregation.windowSeconds must be between 0 (default 30s) and 3600")
		}
	}
	if (cfg.RunID == "") != (cfg.EvidencePath == "") {
		return cfg, fmt.Errorf("runID and evidencePath must be configured together")
	}
	if auto := cfg.Automatic; auto != nil {
		if err := auto.Binding.Validate(); err != nil {
			return cfg, err
		}
		if auto.Binding.RunID != cfg.RunID || auto.Binding.ScopeID != cfg.ScopeID ||
			cfg.EvidencePath == "" || cfg.HelperSHA256 == "" || auto.DrainDirectory == "" ||
			auto.GatewayListen == "" || auto.PollMilliseconds < 100 || auto.PollMilliseconds > 60000 ||
			auto.ExitTimeoutSeconds < 1 || auto.ExitTimeoutSeconds > 3600 ||
			auto.RequestTimeoutSeconds < 1 || auto.RequestTimeoutSeconds > 3600 {
			return cfg, fmt.Errorf("automatic collection requires matching durable binding, helper, drain and gateway limits")
		}
		if _, _, err := net.SplitHostPort(auto.GatewayListen); err != nil {
			return cfg, err
		}
		if auto.ResidencyBounds != nil {
			if err := auto.ResidencyBounds.Validate(time.Duration(cfg.MaxReadSkewSeconds) * time.Second); err != nil {
				return cfg, err
			}
		}
	}
	_, err = labels.Parse(cfg.Selector)
	return cfg, err
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("cpca-meter", flag.ContinueOnError)
	configPath := flags.String("config", "", "Measurement JSON configuration")
	listen := flags.String("listen", "127.0.0.1:8089", "Snapshot HTTP address; use TLS ingress for remote access")
	check := flags.Bool("check", false, "Validate configuration without contacting a cluster or starting a server")
	aggregatorAddr := flags.String("aggregator", "", "Optional upstream Aitra Meter aggregation-service gRPC address (overrides config)")
	windowSeconds := flags.Int("window-seconds", 0, "Optional WindowReport aggregation interval in seconds (default 30)")
	metricsAddr := flags.String("metrics-addr", "", "Optional built-in Aitra Meter aggregation HTTP address for /metrics and /api/v1/namespaces (isolated from showcase dashboard)")
	grpcAddr := flags.String("grpc-addr", "", "Optional built-in Aitra Meter aggregation gRPC listen address")
	clusterName := flags.String("cluster", "", "Optional cluster name for built-in aggregation")
	sqlitePath := flags.String("sqlite-path", "", "Optional SQLite path for built-in aggregation chargeback storage")
	elecCost := flags.Float64("electricity-cost-per-kwh", 0, "Optional electricity cost USD/kWh for built-in aggregation")
	gridCO2 := flags.Float64("grid-gco2-per-kwh", 0, "Optional grid carbon intensity gCO2/kWh for built-in aggregation")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments")
	}
	cfg, err := load(*configPath)
	if err != nil {
		return err
	}
	discovery := meter.KubernetesDiscovery{
		Node: cfg.Node, Namespace: cfg.Namespace, Selector: cfg.Selector, Container: cfg.Container,
		Checkpoint: cfg.Checkpoint, InferencePort: cfg.InferencePort, SkipTransitioning: cfg.SkipTransitioning,
	}
	// Validate the Meter scope before building credentials or touching live resources.
	meterConfig := meter.Config{MeterID: cfg.MeterID, ScopeID: cfg.ScopeID, Node: cfg.Node, RunID: cfg.RunID,
		Mode: cfg.Mode, GPUUUIDs: cfg.GPUUUIDs,
		MaxReadSkew:     time.Duration(cfg.MaxReadSkewSeconds) * time.Second,
		MaxCounterStall: time.Duration(cfg.MaxCounterStallSeconds) * time.Second}
	if cfg.HelperSHA256 != "" {
		meterConfig.EngineReader = &sources.EngineReader{ScriptSHA256: cfg.HelperSHA256}
	}
	if *aggregatorAddr != "" {
		if cfg.Aggregator == nil {
			cfg.Aggregator = &aggregatorConfig{}
		}
		cfg.Aggregator.Address = *aggregatorAddr
	}
	if *metricsAddr != "" {
		if _, _, err := net.SplitHostPort(*metricsAddr); err != nil {
			return fmt.Errorf("invalid -metrics-addr: %w", err)
		}
		if cfg.Aggregation == nil {
			cfg.Aggregation = &aggregationConfig{}
		}
		cfg.Aggregation.MetricsAddr = *metricsAddr
	}
	if *grpcAddr != "" {
		if _, _, err := net.SplitHostPort(*grpcAddr); err != nil {
			return fmt.Errorf("invalid -grpc-addr: %w", err)
		}
		if cfg.Aggregation == nil {
			cfg.Aggregation = &aggregationConfig{}
		}
		cfg.Aggregation.GRPCAddr = *grpcAddr
	}
	if cfg.Aggregation != nil {
		if *clusterName != "" {
			cfg.Aggregation.Cluster = *clusterName
		}
		if *sqlitePath != "" {
			cfg.Aggregation.SQLitePath = *sqlitePath
		}
		if *elecCost > 0 {
			cfg.Aggregation.ElectricityCostPerKWh = *elecCost
		}
		if *gridCO2 > 0 {
			cfg.Aggregation.GridGCO2PerKWh = *gridCO2
		}
	}
	if *windowSeconds > 0 {
		if *windowSeconds > 3600 {
			return fmt.Errorf("window-seconds must be between 1 and 3600")
		}
		if cfg.Aggregation != nil {
			cfg.Aggregation.WindowSeconds = *windowSeconds
		} else {
			if cfg.Aggregator == nil {
				cfg.Aggregator = &aggregatorConfig{}
			}
			cfg.Aggregator.WindowSeconds = *windowSeconds
		}
	}
	energyCfg := map[string]string{"endpoint": cfg.DCGMEndpoint}
	maps.Copy(energyCfg, cfg.EnergyConfig)
	energy, energyName, err := meter.BuildEnergySource(cfg.EnergyProvider, energyCfg)
	if err != nil {
		return err
	}
	inference, inferenceName, err := meter.BuildInferenceReader(cfg.InferenceProvider, cfg.InferenceConfig)
	if err != nil {
		return err
	}
	if _, err := meter.New(meterConfig, discovery, energy, inference); err != nil {
		return err
	}
	if *check {
		fmt.Println("Meter configuration valid; no cluster access or service changes")
		return nil
	}
	if cfg.EvidencePath != "" {
		journal, err := evidence.Open(cfg.EvidencePath)
		if err != nil {
			return err
		}
		defer journal.Close() //nolint:errcheck
		meterConfig.RunID, meterConfig.Journal = cfg.RunID, journal
	}
	var restConfig *rest.Config
	if cfg.Kubeconfig == "" {
		restConfig, err = rest.InClusterConfig()
	} else {
		restConfig, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			&clientcmd.ClientConfigLoadingRules{ExplicitPath: cfg.Kubeconfig},
			&clientcmd.ConfigOverrides{CurrentContext: cfg.Context}).ClientConfig()
	}
	if err != nil {
		return err
	}
	discovery.Client, err = kubernetes.NewForConfig(restConfig)
	if err != nil {
		return err
	}
	var reporter *meter.WindowReporter
	var aggConn *grpc.ClientConn
	var builtInAgg *aggregation.Service
	var builtInStore aggregation.Store
	var service *meter.Meter

	var reportClient measurementv1.MeasurementServiceClient
	var reportWindowSec int
	if cfg.Aggregation != nil && cfg.Aggregation.MetricsAddr != "" {
		if cfg.Aggregation.SQLitePath != "" {
			builtInStore, err = aggregation.NewSQLiteStore(cfg.Aggregation.SQLitePath)
			if err != nil {
				return fmt.Errorf("open aggregation sqlite %s: %w", cfg.Aggregation.SQLitePath, err)
			}
			defer builtInStore.Close() //nolint:errcheck
		} else {
			builtInStore = aggregation.NewMemoryStore()
		}
		builtInAgg = aggregation.NewService(aggregation.Config{
			Cluster:               cfg.Aggregation.Cluster,
			ElectricityCostPerKWh: cfg.Aggregation.ElectricityCostPerKWh,
			GridGCO2PerKWh:        cfg.Aggregation.GridGCO2PerKWh,
			Resolver: aggregation.KubernetesResolver{
				Client:           discovery.Client,
				DefaultNamespace: cfg.Namespace,
			},
			Store: builtInStore,
		})
		reportClient = builtInAgg.InProcessClient()
		reportWindowSec = cfg.Aggregation.WindowSeconds
	} else if cfg.Aggregator != nil && cfg.Aggregator.Address != "" {
		var creds credentials.TransportCredentials
		if cfg.Aggregator.TLS {
			creds = credentials.NewTLS(nil)
		} else {
			creds = insecure.NewCredentials()
		}
		aggConn, err = grpc.NewClient(cfg.Aggregator.Address, grpc.WithTransportCredentials(creds))
		if err != nil {
			return fmt.Errorf("dial aggregation-service %s: %w", cfg.Aggregator.Address, err)
		}
		defer aggConn.Close() //nolint:errcheck
		reportClient = measurementv1.NewMeasurementServiceClient(aggConn)
		reportWindowSec = cfg.Aggregator.WindowSeconds
	}
	if reportClient != nil {
		reporter, err = meter.NewWindowReporter(meter.WindowReporterConfig{
			Node:              cfg.Node,
			GPUUUIDs:          cfg.GPUUUIDs,
			EnergyProvider:    energyName,
			InferenceProvider: inferenceName,
			WindowDuration:    time.Duration(reportWindowSec) * time.Second,
			Client:            reportClient,
			Capture: func(c context.Context) (contract.Snapshot, error) {
				if service == nil {
					return contract.Snapshot{}, fmt.Errorf("meter service not initialized")
				}
				return service.Capture(c)
			},
			Logger: func(format string, args ...any) {
				fmt.Fprintf(os.Stderr, format+"\n", args...)
			},
		})
		if err != nil {
			return err
		}
		meterConfig.OnSnapshot = reporter.Observe
	}
	service, err = meter.New(meterConfig, discovery, energy, inference)
	if err != nil {
		return err
	}
	var automatic *meter.Automatic
	var gateway *workload.Gateway
	if auto := cfg.Automatic; auto != nil {
		root, err := os.OpenRoot(auto.DrainDirectory)
		if err != nil {
			return err
		}
		defer root.Close() //nolint:errcheck
		gateway, err = workload.NewGateway(auto.Binding, os.Getenv("CPCA_GATEWAY_TOKEN"),
			os.Getenv("CPCA_INFERENCE_TOKEN"), time.Duration(auto.RequestTimeoutSeconds)*time.Second, nil)
		if err != nil {
			return err
		}
		automatic, err = meter.NewAutomatic(service, meter.AutomaticConfig{Binding: auto.Binding,
			Interval:    time.Duration(auto.PollMilliseconds) * time.Millisecond,
			ExitTimeout: time.Duration(auto.ExitTimeoutSeconds) * time.Second,
			Router:      gateway, Runtime: sources.RuntimeReader{MaxReadSkew: meterConfig.MaxReadSkew},
			Finals:          sources.FinalFiles{Root: root, ScriptSHA256: cfg.HelperSHA256, MaxReadSkew: meterConfig.MaxReadSkew},
			ResidencyBounds: auto.ResidencyBounds})
		if err != nil {
			return err
		}
	}
	handler, err := meter.Handler(service, os.Getenv("CPCA_METER_TOKEN"),
		meter.HandlerOptions{RequestToken: os.Getenv("CPCA_METER_REQUEST_TOKEN"), Automatic: automatic})
	if err != nil {
		return err
	}
	server := &http.Server{Addr: *listen, Handler: handler, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: meterConfig.MaxReadSkew + 5*time.Second,
		IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	done := make(chan error, 4)
	if builtInAgg != nil {
		aggHTTP := &http.Server{
			Addr:              cfg.Aggregation.MetricsAddr,
			Handler:           builtInAgg.Handler(),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       10 * time.Second,
			WriteTimeout:      15 * time.Second,
			IdleTimeout:       30 * time.Second,
		}
		aggListener, err := net.Listen("tcp", cfg.Aggregation.MetricsAddr)
		if err != nil {
			_ = listener.Close()
			return fmt.Errorf("listen aggregation metrics %s: %w", cfg.Aggregation.MetricsAddr, err)
		}
		defer aggHTTP.Close() //nolint:errcheck
		go func() { done <- aggHTTP.Serve(aggListener) }()
		fmt.Fprintf(os.Stderr, "Built-in Aitra aggregation metrics listening on %s\n", aggListener.Addr())

		if cfg.Aggregation.GRPCAddr != "" {
			grpcLis, err := net.Listen("tcp", cfg.Aggregation.GRPCAddr)
			if err != nil {
				_ = listener.Close()
				return fmt.Errorf("listen aggregation gRPC %s: %w", cfg.Aggregation.GRPCAddr, err)
			}
			grpcSrv := grpc.NewServer()
			measurementv1.RegisterMeasurementServiceServer(grpcSrv, builtInAgg)
			defer grpcSrv.Stop()
			go func() { done <- grpcSrv.Serve(grpcLis) }()
			fmt.Fprintf(os.Stderr, "Built-in Aitra aggregation gRPC listening on %s\n", grpcLis.Addr())
		}
	}
	var gatewayServer *http.Server
	if gateway != nil {
		gatewayServer = &http.Server{Handler: gateway, ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout: 10 * time.Second, WriteTimeout: time.Duration(cfg.Automatic.RequestTimeoutSeconds+5) * time.Second,
			IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
		gatewayListener, err := net.Listen("tcp", cfg.Automatic.GatewayListen)
		if err != nil {
			_ = listener.Close()
			return err
		}
		defer gatewayServer.Close() //nolint:errcheck
		go func() { done <- gatewayServer.Serve(gatewayListener) }()
		workerCtx, stop := context.WithCancel(ctx)
		workerDone := make(chan struct{})
		go func() { defer close(workerDone); _ = automatic.Run(workerCtx) }()
		defer func() { stop(); <-workerDone }()
	}
	if reporter != nil {
		repCtx, repStop := context.WithCancel(ctx)
		repDone := make(chan struct{})
		go func() { defer close(repDone); reporter.Run(repCtx) }()
		defer func() { repStop(); <-repDone }()
	}
	defer server.Close() //nolint:errcheck
	go func() { done <- server.Serve(listener) }()
	fmt.Fprintf(os.Stderr, "CPCA Meter listening on %s; mode=%s scope=%s energy=%s inference=%s\n",
		listener.Addr(), cfg.Mode, cfg.ScopeID, energyName, inferenceName)
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
		if gatewayServer != nil {
			if err := gatewayServer.Shutdown(shutdown); err != nil {
				return err
			}
		}
		err := <-done
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
