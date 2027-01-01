package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"vk-provider-nersc/pkg/iri"
	"vk-provider-nersc/pkg/provider"
)

func TestParsePodLogOptionsAcceptsAirflowStyleQuery(t *testing.T) {
	values := url.Values{
		"container":        []string{"base"},
		"follow":           []string{"True"},
		"timestamps":       []string{"False"},
		"tail_lines":       []string{"10"},
		"since_seconds":    []string{"5"},
		"limit_bytes":      []string{"1024"},
		"_preload_content": []string{"false"},
	}

	opts, err := parsePodLogOptions(values)
	if err != nil {
		t.Fatalf("parsePodLogOptions returned error: %v", err)
	}
	if opts.Container != "base" {
		t.Fatalf("container = %q, want base", opts.Container)
	}
	if !opts.Follow {
		t.Fatal("follow = false, want true")
	}
	if opts.Timestamps {
		t.Fatal("timestamps = true, want false")
	}
	if opts.TailLines == nil || *opts.TailLines != 10 {
		t.Fatalf("tailLines = %v, want 10", opts.TailLines)
	}
	if opts.SinceSeconds == nil || *opts.SinceSeconds != 5 {
		t.Fatalf("sinceSeconds = %v, want 5", opts.SinceSeconds)
	}
	if opts.LimitBytes == nil || *opts.LimitBytes != 1024 {
		t.Fatalf("limitBytes = %v, want 1024", opts.LimitBytes)
	}
}

func TestParsePodLogOptionsAcceptsKubernetesStyleQuery(t *testing.T) {
	values := url.Values{
		"container":                    []string{"base"},
		"follow":                       []string{"true"},
		"previous":                     []string{"false"},
		"timestamps":                   []string{"true"},
		"tailLines":                    []string{"20"},
		"sinceSeconds":                 []string{"30"},
		"sinceTime":                    []string{"2026-06-25T01:09:31Z"},
		"insecureSkipTLSVerifyBackend": []string{"true"},
	}

	opts, err := parsePodLogOptions(values)
	if err != nil {
		t.Fatalf("parsePodLogOptions returned error: %v", err)
	}
	if !opts.Follow {
		t.Fatal("follow = false, want true")
	}
	if opts.Previous {
		t.Fatal("previous = true, want false")
	}
	if !opts.Timestamps {
		t.Fatal("timestamps = false, want true")
	}
	if opts.TailLines == nil || *opts.TailLines != 20 {
		t.Fatalf("tailLines = %v, want 20", opts.TailLines)
	}
	if opts.SinceSeconds == nil || *opts.SinceSeconds != 30 {
		t.Fatalf("sinceSeconds = %v, want 30", opts.SinceSeconds)
	}
	if opts.SinceTime == nil || !opts.SinceTime.Time.Equal(time.Date(2026, 6, 25, 1, 9, 31, 0, time.UTC)) {
		t.Fatalf("sinceTime = %v, want 2026-06-25T01:09:31Z", opts.SinceTime)
	}
	if !opts.InsecureSkipTLSVerifyBackend {
		t.Fatal("insecureSkipTLSVerifyBackend = false, want true")
	}
}

func TestParsePodLogOptionsRejectsMalformedQuery(t *testing.T) {
	_, err := parsePodLogOptions(url.Values{"follow": []string{"maybe"}})
	if err == nil {
		t.Fatal("parsePodLogOptions returned nil error")
	}
}

type noopTokenResolver struct{}

func (noopTokenResolver) TokenForPod(context.Context, *corev1.Pod) (string, error) {
	return "tok", nil
}

func TestBuildProviderConfigFromEnv(t *testing.T) {
	tests := []struct {
		name        string
		env         map[string]string
		wantBackend provider.BackendType
		wantNode    string
		wantAddr    string
		wantErr     bool
	}{
		{
			name:        "defaults to iri when no backend or endpoints set",
			env:         map[string]string{},
			wantBackend: provider.BackendIRI,
			wantNode:    "perlmutter-vk",
			wantAddr:    "127.0.0.1",
		},
		{
			name: "defaults to sfapi when only SF_API_ENDPOINT is set",
			env: map[string]string{
				"SF_API_ENDPOINT": "https://api.nersc.gov/api/v1.2",
				"POD_IP":          "10.244.0.9",
			},
			wantBackend: provider.BackendSFAPI,
			wantNode:    "perlmutter-vk",
			wantAddr:    "10.244.0.9",
		},
		{
			name: "explicit NERSC_API_BACKEND overrides endpoints",
			env: map[string]string{
				"NERSC_API_BACKEND":         "sfapi",
				"IRI_API_ENDPOINT":          "https://api.iri.nersc.gov/api/v2",
				"SF_API_ENDPOINT":           "https://api.nersc.gov/api/v1.2",
				"VK_NODE_NAME":              "custom-node",
				"VK_NODE_IP":                "192.168.1.50",
				"POD_IP":                    "10.244.0.9",
				"IRI_TRANSFER_LOCAL_ROOT":   "/mnt/iri-stage",
				"SFAPI_TRANSFER_LOCAL_ROOT": "/mnt/sf-stage",
				"IRI_SCRATCH_BASE":          "/pscratch/sd/a/alice/vk-provider-nersc",
			},
			wantBackend: provider.BackendSFAPI,
			wantNode:    "custom-node",
			wantAddr:    "192.168.1.50",
		},
		{
			name:    "rejects invalid NERSC_API_BACKEND",
			env:     map[string]string{"NERSC_API_BACKEND": "legacy"},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := buildProviderConfigFromEnv(func(k string) string { return tt.env[k] }, noopTokenResolver{}, nil)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("buildProviderConfigFromEnv returned error: %v", err)
			}
			if cfg.DefaultBackend != tt.wantBackend {
				t.Fatalf("DefaultBackend = %q, want %q", cfg.DefaultBackend, tt.wantBackend)
			}
			if cfg.NodeName != tt.wantNode {
				t.Fatalf("NodeName = %q, want %q", cfg.NodeName, tt.wantNode)
			}
			if cfg.NodeAddress != tt.wantAddr {
				t.Fatalf("NodeAddress = %q, want %q", cfg.NodeAddress, tt.wantAddr)
			}

			prov, err := provider.NewNerscProviderWithConfig(cfg)
			if err != nil {
				t.Fatalf("NewNerscProviderWithConfig returned error: %v", err)
			}
			if prov.DefaultBackend() != tt.wantBackend {
				t.Fatalf("prov.DefaultBackend() = %q, want %q", prov.DefaultBackend(), tt.wantBackend)
			}
		})
	}
}

func TestShouldHandlePodAcceptsIRIAndSFAPICredentials(t *testing.T) {
	const nodeName = "perlmutter-vk"

	if shouldHandlePod(nodeName, nil) {
		t.Fatal("shouldHandlePod(nil) = true, want false")
	}

	iriPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "iri-pod",
			Annotations: map[string]string{"nersc.iri/credentialSecretName": "iri-bearer"},
		},
		Spec: corev1.PodSpec{NodeName: nodeName},
	}
	if !shouldHandlePod(nodeName, iriPod) {
		t.Fatal("shouldHandlePod(iriPod) = false, want true")
	}

	sfPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "sf-pod",
			Annotations: map[string]string{"nersc.sf/credentialSecretName": "sfapi-client"},
		},
		Spec: corev1.PodSpec{NodeName: nodeName},
	}
	if !shouldHandlePod(nodeName, sfPod) {
		t.Fatal("shouldHandlePod(sfPod) = false, want true")
	}

	wrongNodePod := iriPod.DeepCopy()
	wrongNodePod.Spec.NodeName = "other-node"
	if shouldHandlePod(nodeName, wrongNodePod) {
		t.Fatal("shouldHandlePod(wrongNodePod) = true, want false")
	}

	noCredPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "plain"},
		Spec:       corev1.PodSpec{NodeName: nodeName},
	}
	if shouldHandlePod(nodeName, noCredPod) {
		t.Fatal("shouldHandlePod(noCredPod) = true, want false")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

type trackingFlushWriter struct {
	mu               sync.Mutex
	header           http.Header
	statusCode       int
	buf              bytes.Buffer
	flushedSnapshots []string
	firstFlushCh     chan struct{}
	firstFlushOnce   sync.Once
}

func newTrackingFlushWriter() *trackingFlushWriter {
	return &trackingFlushWriter{
		header:       make(http.Header),
		statusCode:   http.StatusOK,
		firstFlushCh: make(chan struct{}),
	}
}

func (w *trackingFlushWriter) Header() http.Header {
	return w.header
}

func (w *trackingFlushWriter) WriteHeader(statusCode int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.statusCode = statusCode
}

func (w *trackingFlushWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *trackingFlushWriter) Flush() {
	w.mu.Lock()
	w.flushedSnapshots = append(w.flushedSnapshots, w.buf.String())
	w.mu.Unlock()
	w.firstFlushOnce.Do(func() {
		close(w.firstFlushCh)
	})
}

func TestHandleContainerLogsFlushesSmallFollowChunks(t *testing.T) {
	var (
		mu       sync.Mutex
		phaseTwo bool
	)
	gate := make(chan struct{})

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		rel := strings.TrimPrefix(r.URL.Path, "/api/v2/")
		switch {
		case rel == "compute/resources":
			_ = json.NewEncoder(w).Encode([]iri.Resource{{ID: "res-jobs", Name: "jobs", Group: "perlmutter"}})
		case rel == "filesystem/resources":
			_ = json.NewEncoder(w).Encode([]iri.Resource{{ID: "res-scratch", Name: "scratch", Group: "perlmutter"}})
		case strings.HasPrefix(rel, "filesystem/mkdir/"):
			_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: "t-mkdir"})
		case strings.HasPrefix(rel, "compute/job/"):
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(iri.Job{ID: "job-1", Status: &iri.JobStatus{State: iri.JobStateActive}})
		case strings.HasPrefix(rel, "compute/status/"):
			mu.Lock()
			done := phaseTwo
			mu.Unlock()
			state := iri.JobStateActive
			if done {
				state = iri.JobStateCompleted
			}
			_ = json.NewEncoder(w).Encode(iri.Job{ID: "job-1", Status: &iri.JobStatus{State: state}})
		case strings.HasPrefix(rel, "filesystem/view/"):
			var req struct {
				Offset int64 `json:"offset"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			done := phaseTwo
			mu.Unlock()
			switch {
			case req.Offset == 0:
				_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: "t-chunk1"})
			case !done:
				select {
				case <-gate:
					mu.Lock()
					phaseTwo = true
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: "t-chunk2"})
				case <-r.Context().Done():
					return
				}
			case req.Offset == int64(len("chunk-1\n")):
				_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: "t-chunk2"})
			default:
				_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: "t-empty"})
			}
		case rel == "task/t-mkdir":
			_ = json.NewEncoder(w).Encode(iri.Task{ID: "t-mkdir", Status: iri.TaskStatusCompleted, Result: map[string]any{"output": "ok"}})
		case rel == "task/t-chunk1":
			_ = json.NewEncoder(w).Encode(iri.Task{ID: "t-chunk1", Status: iri.TaskStatusCompleted, Result: map[string]any{"output": "chunk-1\n"}})
		case rel == "task/t-chunk2":
			_ = json.NewEncoder(w).Encode(iri.Task{ID: "t-chunk2", Status: iri.TaskStatusCompleted, Result: map[string]any{"output": "chunk-2\n"}})
		case rel == "task/t-empty":
			_ = json.NewEncoder(w).Encode(iri.Task{ID: "t-empty", Status: iri.TaskStatusCompleted, Result: map[string]any{"output": ""}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	hc := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if err := req.Context().Err(); err != nil {
				return nil, err
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			return rec.Result(), nil
		}),
	}

	prov, err := provider.NewNerscProviderWithConfig(provider.ProviderConfig{
		DefaultBackend: provider.BackendIRI,
		IRIEndpoint:    "https://iri.test.local/api/v2",
		IRIScratchBase: "/pscratch/sd/a/alice/vk-provider-nersc",
		TokenResolver:  noopTokenResolver{},
		IRIServiceOptions: []iri.ServiceOption{
			iri.WithHTTPClient(hc),
			iri.WithTaskPollBackoff(time.Millisecond, 5*time.Millisecond),
		},
	})
	if err != nil {
		t.Fatalf("NewNerscProviderWithConfig: %v", err)
	}
	prov.SetLogPollInterval(5 * time.Millisecond)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "stream-pod",
			Namespace:   "default",
			Annotations: map[string]string{"nersc.slurm/account": "m1234"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "main", Image: "ubuntu:24.04", Command: []string{"echo", "hi"}}},
		},
	}
	if err := prov.CreatePod(context.Background(), pod); err != nil {
		t.Fatalf("CreatePod: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req := httptest.NewRequest(http.MethodGet, "/containerLogs/default/stream-pod/main?follow=true", nil).WithContext(ctx)
	fw := newTrackingFlushWriter()
	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		handleContainerLogs(prov).ServeHTTP(fw, req)
	}()

	// Verify the <4 KiB first chunk ("chunk-1\n") is flushed immediately while the stream is still open!
	select {
	case <-fw.firstFlushCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first live chunk flush")
	}

	fw.mu.Lock()
	firstSnapshot := fw.flushedSnapshots[0]
	fw.mu.Unlock()
	if firstSnapshot != "chunk-1\n" {
		t.Fatalf("first flushed snapshot = %q, want %q", firstSnapshot, "chunk-1\n")
	}

	close(gate)

	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for streaming log handler to finish")
	}

	fw.mu.Lock()
	defer fw.mu.Unlock()
	if got := fw.buf.String(); got != "chunk-1\nchunk-2\n" {
		t.Fatalf("full streamed body = %q, want %q", got, "chunk-1\nchunk-2\n")
	}
	if len(fw.flushedSnapshots) < 2 {
		t.Fatalf("flush count = %d (%v), want >= 2", len(fw.flushedSnapshots), fw.flushedSnapshots)
	}
}
