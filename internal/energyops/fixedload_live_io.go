package energyops

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

type fixedLoadLiveLease struct {
	client kubernetes.Interface
	cfg    FixedLoadLiveConfig
	owner  string
	stop   chan struct{}
	done   chan struct{}
	mu     sync.Mutex
	err    error
}

func acquireFixedLoadLiveLease(ctx context.Context, client kubernetes.Interface, cfg FixedLoadLiveConfig) (*fixedLoadLiveLease, error) {
	api := client.CoordinationV1().Leases(cfg.Request.Target.Namespace)
	l := &fixedLoadLiveLease{client: client, cfg: cfg, owner: cfg.Request.RunID + "/" + rand.Text(),
		stop: make(chan struct{}), done: make(chan struct{})}
	current, err := api.Get(ctx, cfg.LeaseName, metav1.GetOptions{})
	now := metav1.NewMicroTime(time.Now().UTC())
	if apierrors.IsNotFound(err) {
		current = &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: cfg.LeaseName,
			Annotations: map[string]string{"energyops/target-uid": cfg.Request.Target.UID}},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: &l.owner, LeaseDurationSeconds: &cfg.LeaseSeconds,
				AcquireTime: &now, RenewTime: &now}}
		_, err = api.Create(ctx, current, metav1.CreateOptions{})
	} else if err == nil {
		occupied := current.Spec.HolderIdentity != nil && *current.Spec.HolderIdentity != ""
		if current.Annotations["energyops/target-uid"] != cfg.Request.Target.UID || occupied {
			return nil, fmt.Errorf("named Lease belongs to another or unfinished run; recovery is required")
		}
		current.Spec = coordinationv1.LeaseSpec{HolderIdentity: &l.owner, LeaseDurationSeconds: &cfg.LeaseSeconds,
			AcquireTime: &now, RenewTime: &now}
		_, err = api.Update(ctx, current, metav1.UpdateOptions{})
	}
	if err != nil {
		return nil, err
	}
	// Renewal must cover bounded cleanup after the experiment context is cancelled.
	go l.renew(context.WithoutCancel(ctx))
	return l, nil
}

func (l *fixedLoadLiveLease) check(ctx context.Context) error {
	l.mu.Lock()
	err := l.err
	l.mu.Unlock()
	if err != nil {
		return err
	}
	current, err := l.client.CoordinationV1().Leases(l.cfg.Request.Target.Namespace).Get(ctx, l.cfg.LeaseName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if current.Spec.HolderIdentity == nil || *current.Spec.HolderIdentity != l.owner ||
		current.Annotations["energyops/target-uid"] != l.cfg.Request.Target.UID ||
		current.Spec.RenewTime == nil || current.Spec.LeaseDurationSeconds == nil ||
		time.Since(current.Spec.RenewTime.Time) >= time.Duration(*current.Spec.LeaseDurationSeconds)*time.Second {
		return fmt.Errorf("single-writer Lease was lost or expired")
	}
	return nil
}

func (l *fixedLoadLiveLease) renew(parent context.Context) {
	defer close(l.done)
	ticker := time.NewTicker(time.Duration(l.cfg.LeaseSeconds) * time.Second / 3)
	defer ticker.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(parent, time.Duration(l.cfg.LeaseSeconds)*time.Second/3)
			err := l.check(ctx)
			if err == nil {
				api := l.client.CoordinationV1().Leases(l.cfg.Request.Target.Namespace)
				current, getErr := api.Get(ctx, l.cfg.LeaseName, metav1.GetOptions{})
				err = getErr
				if err == nil {
					if current.Spec.HolderIdentity == nil || *current.Spec.HolderIdentity != l.owner {
						err = fmt.Errorf("lease owner changed before renewal")
					} else {
						now := metav1.NewMicroTime(time.Now().UTC())
						current.Spec.RenewTime = &now
						_, err = api.Update(ctx, current, metav1.UpdateOptions{})
					}
				}
			}
			cancel()
			if err != nil {
				l.mu.Lock()
				l.err = fmt.Errorf("lease renewal failed; writes fenced: %w", err)
				l.mu.Unlock()
				return
			}
		}
	}
}

func (l *fixedLoadLiveLease) close(cleanupComplete bool) {
	close(l.stop)
	<-l.done
	if !cleanupComplete {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	api := l.client.CoordinationV1().Leases(l.cfg.Request.Target.Namespace)
	current, err := api.Get(ctx, l.cfg.LeaseName, metav1.GetOptions{})
	if err != nil || current.Spec.HolderIdentity == nil || *current.Spec.HolderIdentity != l.owner {
		return
	}
	empty := ""
	current.Spec.HolderIdentity = &empty
	if _, err := api.Update(ctx, current, metav1.UpdateOptions{}); err != nil {
		logf("release fixed-load Lease: %v", err)
	}
}

type fixedLoadProcessDriver struct {
	cmd     *exec.Cmd
	input   io.WriteCloser
	lines   *bufio.Scanner
	timeout time.Duration
}

func fixedLoadOwner(driver FixedLoadLiveDriver, leaseOwner string) map[string]any {
	childPID := 0
	if process, ok := driver.(*fixedLoadProcessDriver); ok {
		childPID = process.cmd.Process.Pid
	}
	return map[string]any{"coordinatorPID": os.Getpid(), "driverPID": childPID, "leaseOwner": leaseOwner}
}

// NewFixedLoadProcessDriver starts load/sensors and native-K handoff over private standard I/O.
func NewFixedLoadProcessDriver(script string, timeout time.Duration) (FixedLoadLiveDriver, error) {
	cmd := exec.Command("python3", script, "--driver")
	input, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		_ = input.Close()
		return nil, err
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		_ = input.Close()
		return nil, err
	}
	lines := bufio.NewScanner(output)
	lines.Buffer(make([]byte, 4096), 1<<20)
	return &fixedLoadProcessDriver{cmd: cmd, input: input, lines: lines, timeout: timeout}, nil
}

func (d *fixedLoadProcessDriver) Call(ctx context.Context, op string, input, output any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	request := map[string]any{"op": op, "input": input}
	if deadline, ok := ctx.Deadline(); ok {
		request["deadlineAt"] = deadline.UTC()
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintln(d.input, string(raw)); err != nil {
		return err
	}
	type response struct {
		raw []byte
		err error
	}
	done := make(chan response, 1)
	go func() {
		if !d.lines.Scan() {
			err := d.lines.Err()
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			done <- response{err: err}
			return
		}
		done <- response{raw: append([]byte(nil), d.lines.Bytes()...)}
	}()
	timer := time.NewTimer(d.timeout)
	defer timer.Stop()
	select {
	case <-timer.C:
		_ = d.cmd.Process.Kill()
		<-done
		return fmt.Errorf("live adapter %s timed out", op)
	case result := <-done:
		if result.err != nil {
			return result.err
		}
		var reply struct {
			Error  string          `json:"error"`
			Result json.RawMessage `json:"result"`
		}
		if err := json.Unmarshal(result.raw, &reply); err != nil {
			return err
		}
		if reply.Error != "" {
			return fmt.Errorf("live adapter %s: %s", op, reply.Error)
		}
		if output != nil {
			return json.Unmarshal(reply.Result, output)
		}
		return nil
	}
}

func (d *fixedLoadProcessDriver) Close() error {
	_ = d.input.Close()
	done := make(chan error, 1)
	go func() { done <- d.cmd.Wait() }()
	timer := time.NewTimer(d.timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		_ = d.cmd.Process.Kill()
		if err := <-done; err != nil {
			return fmt.Errorf("live adapter shutdown timed out: %w", err)
		}
		return fmt.Errorf("live adapter did not shut down")
	}
}
