package sources

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
)

var dockerID = regexp.MustCompile(`^[0-9a-f]{64}$`)
var hostPID = regexp.MustCompile(`^[1-9][0-9]*$`)

// ErrReleasePending means a valid source still observes a live container or GPU PID.
var ErrReleasePending = errors.New("physical GPU release pending")

const inspectIdentity = `{"id":{{json .Id}},"podUID":{{json (index .Config.Labels "io.kubernetes.pod.uid")}},"state":{{json .State}}}`

// CommandRunner is injectable for offline tests; no command is passed to a shell.
type CommandRunner func(context.Context, string, ...string) ([]byte, error)

// RuntimeReader proves Docker process ownership and GPU process disappearance.
// Other runtimes fail closed until an equivalent identity source is implemented.
type RuntimeReader struct {
	Run         CommandRunner
	MaxReadSkew time.Duration
}

type runtimeIdentity struct {
	ID     string `json:"id"`
	PodUID string `json:"podUID"`
	State  struct {
		Status  string `json:"Status"`
		Running *bool  `json:"Running"`
		PID     *int   `json:"Pid"`
	} `json:"state"`
}

type gpuProcess struct {
	GPU string `json:"gpuUUID"`
	PID string `json:"pid"`
}

// RuntimeOwnership is archived while the engine's GPU processes are still alive.
type RuntimeOwnership struct {
	Binding         contract.Binding        `json:"binding"`
	Point           contract.LifecyclePoint `json:"point"`
	StartedAt       time.Time               `json:"startedAt"`
	CompletedAt     time.Time               `json:"completedAt"`
	KnownGPUPIDs    []string                `json:"knownGPUPIDs"`
	InspectDigest   string                  `json:"inspectDigest"`
	TopDigest       string                  `json:"topDigest"`
	InventoryDigest string                  `json:"inventoryDigest"`
}

func sourceDigest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type boundedOutput struct{ bytes.Buffer }

func (w *boundedOutput) Write(value []byte) (int, error) {
	if w.Len()+len(value) > 1<<20 {
		return 0, fmt.Errorf("runtime evidence exceeds size limit")
	}
	return w.Buffer.Write(value)
}

func runtimeCommand(ctx context.Context, name string, args ...string) ([]byte, error) {
	command := exec.CommandContext(ctx, name, args...) //nolint:gosec // Fixed commands/arguments; container IDs are strictly checked.
	var output boundedOutput
	command.Stdout = &output
	// Do not archive unrelated Docker diagnostics or container configuration.
	if err := command.Run(); err != nil {
		return nil, fmt.Errorf("%s evidence command failed: %w", name, err)
	}
	return output.Bytes(), nil
}

func (r RuntimeReader) command(ctx context.Context, name string, args ...string) ([]byte, error) {
	run := r.Run
	if run == nil {
		run = runtimeCommand
	}
	raw, err := run(ctx, name, args...)
	if err != nil {
		return nil, err
	}
	if len(raw) > 1<<20 {
		return nil, fmt.Errorf("oversized runtime source")
	}
	return raw, nil
}

func parseContainerRef(processID string) (string, string, error) {
	for _, rt := range []string{"docker", "containerd"} {
		if id, ok := strings.CutPrefix(processID, rt+"://"); ok {
			if !dockerID.MatchString(id) {
				return "", "", fmt.Errorf("an immutable full 64-hex container ID is required")
			}
			return rt, id, nil
		}
	}
	return "", "", fmt.Errorf("supported container runtime prefix (docker:// or containerd://) is required")
}

type crictlInspect struct {
	Status struct {
		ID     string            `json:"id"`
		State  string            `json:"state"`
		Labels map[string]string `json:"labels"`
	} `json:"status"`
	Info struct {
		PID *int `json:"pid"`
	} `json:"info"`
}

func (r RuntimeReader) inspect(ctx context.Context, point contract.LifecyclePoint) (runtimeIdentity, []byte, error) {
	var out runtimeIdentity
	rt, id, err := parseContainerRef(point.ProcessID)
	if err != nil || !safeIdentity.MatchString(point.PodUID) {
		return out, nil, fmt.Errorf("an immutable full container ID (docker:// or containerd://) and Pod UID are required")
	}
	if rt == "docker" {
		raw, err := r.command(ctx, "docker", "inspect", "--type", "container", id, "--format", inspectIdentity)
		if err != nil {
			return out, nil, err
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return out, nil, err
		}
		if out.ID != id || out.PodUID != point.PodUID || out.State.Running == nil || out.State.PID == nil {
			return out, nil, fmt.Errorf("runtime container/Pod identity or state mismatch")
		}
		return out, raw, nil
	}
	raw, err := r.command(ctx, "crictl", "inspect", "-o", "json", id)
	if err != nil {
		return out, nil, err
	}
	var cri crictlInspect
	if err := json.Unmarshal(raw, &cri); err != nil {
		return out, nil, err
	}
	out.ID = cri.Status.ID
	out.PodUID = cri.Status.Labels["io.kubernetes.pod.uid"]
	running := cri.Status.State == "CONTAINER_RUNNING"
	switch cri.Status.State {
	case "CONTAINER_RUNNING":
		out.State.Status = "running"
	case "CONTAINER_EXITED":
		out.State.Status = "exited"
	default:
		out.State.Status = strings.ToLower(strings.TrimPrefix(cri.Status.State, "CONTAINER_"))
	}
	out.State.Running = &running
	pid := 0
	if cri.Info.PID != nil {
		pid = *cri.Info.PID
	}
	out.State.PID = &pid
	if out.ID != id || out.PodUID != point.PodUID || out.State.Running == nil || out.State.PID == nil {
		return out, nil, fmt.Errorf("runtime container/Pod identity or state mismatch")
	}
	return out, raw, nil
}

func (r RuntimeReader) containerHostPIDs(ctx context.Context, point contract.LifecyclePoint, rootPID int) (map[string]bool, []byte, error) {
	rt, id, err := parseContainerRef(point.ProcessID)
	if err != nil {
		return nil, nil, err
	}
	if rt == "docker" {
		top, err := r.command(ctx, "docker", "top", id, "-eo", "pid")
		if err != nil {
			return nil, nil, err
		}
		lines := strings.Fields(string(top))
		if len(lines) < 2 || lines[0] != "PID" {
			return nil, nil, fmt.Errorf("missing container host PID inventory")
		}
		pids := map[string]bool{}
		for _, pid := range lines[1:] {
			if !validPID(pid) || pids[pid] {
				return nil, nil, fmt.Errorf("malformed container host PID inventory")
			}
			pids[pid] = true
		}
		return pids, top, nil
	}
	raw, err := r.command(ctx, "ps", "-eo", "pid=,ppid=")
	if err != nil {
		return nil, nil, err
	}
	children := map[string][]string{}
	present := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 || !validPID(fields[0]) {
			continue
		}
		present[fields[0]] = true
		children[fields[1]] = append(children[fields[1]], fields[0])
	}
	root := strconv.Itoa(rootPID)
	if !present[root] {
		return nil, nil, fmt.Errorf("missing containerd root host PID %s in process table", root)
	}
	pids := map[string]bool{root: true}
	queue := []string{root}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, child := range children[cur] {
			if !pids[child] {
				pids[child] = true
				queue = append(queue, child)
			}
		}
	}
	return pids, raw, nil
}

func validPID(pid string) bool {
	value, err := strconv.ParseUint(pid, 10, 32)
	return err == nil && value > 0 && hostPID.MatchString(pid)
}

func (r RuntimeReader) inventory(ctx context.Context) ([]gpuProcess, []byte, error) {
	raw, err := r.command(ctx, "nvidia-smi", "--query-compute-apps=gpu_uuid,pid", "--format=csv,noheader,nounits")
	if err != nil {
		return nil, nil, err
	}
	var rows []gpuProcess
	seen := map[gpuProcess]bool{}
	text := strings.TrimSpace(string(raw))
	if text == "" {
		return rows, raw, nil
	}
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Split(line, ",")
		if len(fields) != 2 {
			return nil, nil, fmt.Errorf("malformed GPU process inventory")
		}
		row := gpuProcess{GPU: strings.TrimSpace(fields[0]), PID: strings.TrimSpace(fields[1])}
		if !strings.HasPrefix(row.GPU, "GPU-") || !validPID(row.PID) || seen[row] {
			return nil, nil, fmt.Errorf("unknown or duplicate GPU process identity")
		}
		seen[row] = true
		rows = append(rows, row)
	}
	return rows, raw, nil
}

// RecordOwnership archives observed host GPU PIDs before a container disappears.
func (r RuntimeReader) RecordOwnership(ctx context.Context, journal *evidence.Journal,
	binding contract.Binding, point contract.LifecyclePoint) (evidence.Record, error) {
	if journal == nil || r.MaxReadSkew <= 0 {
		return evidence.Record{}, fmt.Errorf("durable journal and bounded runtime acquisition required")
	}
	if err := binding.Validate(); err != nil {
		return evidence.Record{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, r.MaxReadSkew)
	defer cancel()
	start := time.Now().UTC()
	lifecycles, err := journal.Lifecycles(ctx, binding, start, r.MaxReadSkew)
	if err != nil {
		return evidence.Record{}, err
	}
	state, exists := lifecycles.Processes[point.PodUID]
	if !exists || state.Final != nil || !state.Last.SameProcess(point) ||
		!state.Last.At.Equal(point.At) || state.Last.Tokens != point.Tokens {
		return evidence.Record{}, fmt.Errorf("ownership requires a registered live Meter lifecycle point")
	}
	identity, inspectRaw, err := r.inspect(ctx, point)
	if err != nil {
		return evidence.Record{}, err
	}
	if identity.State.Status != "running" || !*identity.State.Running || *identity.State.PID <= 0 {
		return evidence.Record{}, fmt.Errorf("cannot establish GPU process ownership after container exit")
	}
	containerPIDs, top, err := r.containerHostPIDs(ctx, point, *identity.State.PID)
	if err != nil {
		return evidence.Record{}, err
	}
	rows, inventoryRaw, err := r.inventory(ctx)
	if err != nil {
		return evidence.Record{}, err
	}
	known := map[string]bool{}
	ownedGPUs := map[string]bool{}
	for _, row := range rows {
		if !slices.Contains(point.GPUUUIDs, row.GPU) {
			continue
		}
		if !containerPIDs[row.PID] {
			return evidence.Record{}, fmt.Errorf("foreign GPU process occupies an exclusive target allocation")
		}
		known[row.PID], ownedGPUs[row.GPU] = true, true
	}
	if len(ownedGPUs) != len(point.GPUUUIDs) || len(ownedGPUs) == 0 {
		return evidence.Record{}, fmt.Errorf("not every assigned GPU has observed engine processes")
	}
	after, _, err := r.inspect(ctx, point)
	if err != nil || after.State.Status != "running" || !*after.State.Running ||
		*after.State.PID != *identity.State.PID {
		return evidence.Record{}, fmt.Errorf("container state changed during ownership acquisition")
	}
	owner := RuntimeOwnership{Binding: binding, Point: point, StartedAt: start, CompletedAt: time.Now().UTC(),
		InspectDigest: sourceDigest(inspectRaw), TopDigest: sourceDigest(top), InventoryDigest: sourceDigest(inventoryRaw)}
	for pid := range known {
		owner.KnownGPUPIDs = append(owner.KnownGPUPIDs, pid)
	}
	slices.Sort(owner.KnownGPUPIDs)
	if err := ctx.Err(); err != nil {
		return evidence.Record{}, err
	}
	raw, err := json.Marshal(owner)
	if err != nil {
		return evidence.Record{}, err
	}
	return journal.Put(ctx, "runtime-owner", sourceDigest(raw), binding.ScopeID, binding.RunID, owner.CompletedAt, owner)
}

// CollectRelease requires archived ownership, a final counter, terminal runtime
// state and a successful global GPU PID read. Missing containers are not guessed.
func (r RuntimeReader) CollectRelease(ctx context.Context, journal *evidence.Journal,
	binding contract.Binding, final contract.LifecyclePoint, ownershipID string) (contract.LifecycleEvent, error) {
	var out contract.LifecycleEvent
	if journal == nil || r.MaxReadSkew <= 0 {
		return out, fmt.Errorf("durable bounded runtime source required")
	}
	ctx, cancel := context.WithTimeout(ctx, r.MaxReadSkew)
	defer cancel()
	record, err := journal.Get(ctx, "runtime-owner", ownershipID, binding.ScopeID, binding.RunID)
	if err != nil {
		return out, err
	}
	var owner RuntimeOwnership
	if err := json.Unmarshal(record.Body, &owner); err != nil {
		return out, err
	}
	if owner.Binding != binding || !owner.Point.SameProcess(final) || len(owner.KnownGPUPIDs) == 0 ||
		owner.CompletedAt.After(final.At) || owner.StartedAt.After(owner.CompletedAt) {
		return out, fmt.Errorf("GPU ownership does not bind this finalized process")
	}
	existing, err := journal.Get(ctx, "lifecycle", "release/"+final.PodUID+"/"+final.EngineBootID,
		binding.ScopeID, binding.RunID)
	if err == nil {
		if err := json.Unmarshal(existing.Body, &out); err != nil {
			return out, err
		}
		if out.Binding != binding || !out.Point.SameProcess(final) || out.Point.Tokens != final.Tokens ||
			!slices.Equal(out.KnownGPUPIDs, owner.KnownGPUPIDs) {
			return out, fmt.Errorf("stored release does not match the finalized process")
		}
		return out, out.Validate(binding, time.Now(), r.MaxReadSkew)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	start := time.Now().UTC()
	identity, inspectRaw, err := r.inspect(ctx, final)
	if err != nil {
		return out, err
	}
	if !slices.Contains([]string{"exited", "dead"}, identity.State.Status) ||
		*identity.State.Running || *identity.State.PID != 0 {
		return out, fmt.Errorf("%w: container is not terminal", ErrReleasePending)
	}
	rows, inventoryRaw, err := r.inventory(ctx)
	if err != nil {
		return out, err
	}
	for _, row := range rows {
		if slices.Contains(owner.KnownGPUPIDs, row.PID) {
			return out, fmt.Errorf("%w: known engine GPU process is still present", ErrReleasePending)
		}
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	raw, err := json.Marshal(struct {
		OwnerDigest     string
		InspectDigest   string
		InventoryDigest string
	}{record.Digest, sourceDigest(inspectRaw), sourceDigest(inventoryRaw)})
	if err != nil {
		return out, err
	}
	final.At = time.Now().UTC()
	out = contract.LifecycleEvent{Binding: binding, Kind: "release", Point: final,
		StartedAt: start, SnapshotID: "release-" + sourceDigest(raw), SourceDigest: sourceDigest(raw),
		Source: "meter-runtime", ContainerState: identity.State.Status,
		KnownGPUPIDs: owner.KnownGPUPIDs, ObservedGPUPIDs: []string{}, GPUProcessesGone: true}
	if _, err := journal.RecordLifecycle(ctx, out, out.Point.At, r.MaxReadSkew); err != nil {
		return out, err
	}
	return out, nil
}
