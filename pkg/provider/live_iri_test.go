package provider

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"vk-provider-nersc/pkg/iri"
)

var (
	liveIRIFlag       = flag.Bool("live-iri", false, "run live Perlmutter IRI v2 smoke test using ~/.ssh/nersc-token")
	liveIRIEndpoint   = flag.String("live-iri-endpoint", iri.DefaultEndpoint, "IRI v2 API endpoint for live smoke test")
	liveIRITokenFile  = flag.String("live-iri-token-file", "", "path to IRI bearer token file (defaults to ~/.ssh/nersc-token)")
	liveIRIAccount    = flag.String("live-iri-account", "", "Slurm account for live smoke test (falls back to IRI_ACCOUNT)")
	liveIRIQOS        = flag.String("live-iri-qos", "debug", "Slurm QOS/queue for live smoke test")
	liveIRIConstraint = flag.String("live-iri-constraint", "cpu", "Slurm constraint for live smoke test")
	liveIRITime       = flag.String("live-iri-time", "30:00", "Slurm walltime for live smoke test")
)

func TestLiveIRIPerlmutterHelloWorld(t *testing.T) {
	if !*liveIRIFlag {
		t.Skip("skipping live Perlmutter IRI v2 test; pass -args -live-iri to enable")
	}

	tokenPath := strings.TrimSpace(*liveIRITokenFile)
	if tokenPath == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			t.Fatalf("resolve user home dir: %v", err)
		}
		tokenPath = filepath.Join(home, ".ssh", "nersc-token")
	}
	rawToken, err := os.ReadFile(tokenPath)
	if err != nil {
		t.Fatalf("read token file %s: %v", tokenPath, err)
	}
	token := strings.TrimSpace(string(rawToken))
	if token == "" {
		t.Fatalf("token file %s is empty", tokenPath)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	endpoint := strings.TrimSpace(*liveIRIEndpoint)
	svc, err := iri.NewService(endpoint)
	if err != nil {
		t.Fatalf("NewService(%q): %v", endpoint, err)
	}
	iriClient := svc.Client(token)

	computeRes, err := iriClient.ComputeResources(ctx)
	if err != nil {
		t.Fatalf("ComputeResources: %v", err)
	}
	t.Logf("Discovered %d compute resource(s) on %s", len(computeRes), endpoint)

	fsRes, err := iriClient.FilesystemResources(ctx)
	if err != nil {
		t.Fatalf("FilesystemResources: %v", err)
	}
	t.Logf("Discovered %d filesystem resource(s) on %s", len(fsRes), endpoint)

	username, err := iriClient.WhoAmI(ctx)
	if err != nil {
		t.Fatalf("WhoAmI: %v", err)
	}
	t.Logf("Authenticated via IRI v2 as username=%q", username)

	scratchBase, err := iriClient.ResolveScratchBase(ctx)
	if err != nil {
		t.Fatalf("ResolveScratchBase: %v", err)
	}
	t.Logf("Resolved Perlmutter scratch base: %s", scratchBase)

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "iri-bearer",
			Namespace: "default",
		},
		Data: map[string][]byte{
			"bearer_token": []byte(token),
		},
	}
	k8sClient := fake.NewSimpleClientset(secret)

	prov, err := NewNerscProviderWithConfig(ProviderConfig{
		DefaultBackend: BackendIRI,
		IRIEndpoint:    endpoint,
		NodeName:       "perlmutter-vk",
		TokenResolver:  NewSecretTokenResolver(k8sClient.CoreV1()),
	})
	if err != nil {
		t.Fatalf("NewNerscProviderWithConfig: %v", err)
	}

	if err := prov.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	account := strings.TrimSpace(*liveIRIAccount)
	if account == "" {
		account = strings.TrimSpace(os.Getenv("IRI_ACCOUNT"))
	}
	if account == "" {
		t.Fatal("Slurm account is required via -live-iri-account or IRI_ACCOUNT")
	}

	podName := fmt.Sprintf("vk-iri-hello-%d", time.Now().Unix())
	helloMarker := fmt.Sprintf("hello world from vk-provider-nersc IRI v2 (%s)", podName)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: "default",
			UID:       types.UID(fmt.Sprintf("live-test-%d", time.Now().UnixNano())),
			Annotations: map[string]string{
				"nersc.vk/backend":               "iri",
				"nersc.iri/credentialSecretName": "iri-bearer",
				"nersc.slurm/account":            account,
				"nersc.slurm/time":               *liveIRITime,
				"nersc.slurm/qos":                *liveIRIQOS,
				"nersc.slurm/constraint":         *liveIRIConstraint,
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{
				{
					Name:    "hello",
					Image:   "docker.io/library/alpine:3.19",
					Command: []string{"/bin/sh", "-lc"},
					Args: []string{
						fmt.Sprintf("echo %q && echo host=$(hostname) && uname -srm", helloMarker),
					},
				},
			},
		},
	}

	t.Logf("Submitting Pod default/%s (-A %s -t %s -q %s -C %s)...",
		podName, account, *liveIRITime, *liveIRIQOS, *liveIRIConstraint)
	if err := prov.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod failed: %v", err)
	}

	state, ok := prov.jobStateForPodKey("default/" + podName)
	if !ok {
		t.Fatalf("expected pod state to be tracked after CreatePod")
	}
	t.Logf("Submitted Slurm/IRI job_id=%s stdoutPath=%s", state.jobID, state.stdoutPath)

	podScratchDir := path.Join(scratchBase, podName)
	reachedTerminal := false
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cleanupCancel()
		if !reachedTerminal {
			t.Logf("Cleaning up non-terminal job %s via DeletePod...", state.jobID)
			if delErr := prov.DeletePod(cleanupCtx, pod); delErr != nil {
				t.Logf("Warning: DeletePod cleanup error: %v", delErr)
			}
		}
		if rmErr := iriClient.Remove(cleanupCtx, "scratch", podScratchDir); rmErr != nil {
			t.Logf("Warning: scratch directory cleanup (%s) error: %v", podScratchDir, rmErr)
		} else {
			t.Logf("Cleaned up remote scratch directory %s", podScratchDir)
		}
	}()

	var currentPod *corev1.Pod
	lastPhase := corev1.PodPhase("")
	pollTicker := time.NewTicker(5 * time.Second)
	defer pollTicker.Stop()

	for {
		gotPod, err := prov.GetPod(ctx, "default", podName)
		if err != nil {
			t.Logf("Transient GetPod error: %v", err)
		} else {
			currentPod = gotPod
			if currentPod.Status.Phase != lastPhase {
				t.Logf("Pod phase -> %s (reason=%q message=%q)",
					currentPod.Status.Phase, currentPod.Status.Reason, currentPod.Status.Message)
				lastPhase = currentPod.Status.Phase
			}
			if currentPod.Status.Phase == corev1.PodSucceeded || currentPod.Status.Phase == corev1.PodFailed {
				reachedTerminal = true
				break
			}
		}

		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for job %s to reach terminal state (last phase=%s)", state.jobID, lastPhase)
		case <-pollTicker.C:
		}
	}

	rawJob, jobErr := iriClient.GetJob(ctx, "jobs", state.jobID, false)
	if jobErr == nil && rawJob.Status != nil {
		exitCode := 0
		if rawJob.Status.ExitCode != nil {
			exitCode = *rawJob.Status.ExitCode
		}
		t.Logf("Final IRI JobStatus: state=%s exit_code=%d message=%q",
			rawJob.Status.State, exitCode, rawJob.Status.Message)
	}

	logReader, logErr := prov.GetPodLogs(ctx, "default", podName, "hello", &corev1.PodLogOptions{})
	var logs string
	if logErr != nil {
		t.Logf("GetPodLogs error: %v", logErr)
	} else {
		defer logReader.Close()
		rawLogs, readErr := io.ReadAll(logReader)
		if readErr != nil {
			t.Fatalf("read pod logs: %v", readErr)
		}
		logs = string(rawLogs)
		t.Logf("=== Retrieved Perlmutter Job Logs ===\n%s\n=====================================", logs)
	}

	if currentPod.Status.Phase != corev1.PodSucceeded {
		exitCode := int32(-1)
		if len(currentPod.Status.ContainerStatuses) > 0 && currentPod.Status.ContainerStatuses[0].State.Terminated != nil {
			exitCode = currentPod.Status.ContainerStatuses[0].State.Terminated.ExitCode
		}
		t.Fatalf("expected PodSucceeded, got %s (exitCode=%d, message=%q)",
			currentPod.Status.Phase, exitCode, currentPod.Status.Message)
	}
	if logErr != nil {
		t.Fatalf("expected GetPodLogs to succeed, got: %v", logErr)
	}
	if !strings.Contains(logs, helloMarker) {
		t.Fatalf("expected logs to contain %q, got:\n%s", helloMarker, logs)
	}
}
