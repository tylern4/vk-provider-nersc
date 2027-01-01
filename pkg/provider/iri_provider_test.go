package provider

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	globusapi "vk-provider-nersc/pkg/globus"
	"vk-provider-nersc/pkg/iri"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (fn roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func httpClientForHandler(h http.Handler) *http.Client {
	return &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if err := req.Context().Err(); err != nil {
				return nil, err
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			return rec.Result(), nil
		}),
	}
}

type mockIRIServer struct {
	mu                  sync.Mutex
	computeErrStatus    int
	storageNotImpl      bool
	scratchPath         string
	whoamiUsername      string
	operations          []string
	mkdirPaths          []string
	uploadedFiles       map[string][]byte
	remoteFiles         map[string][]byte
	submittedSpecs      []iri.JobSpec
	idempotencyKeys     []string
	authHeaders         []string
	cancelledJobs       []string
	jobs                map[string]iri.Job
	statusCallback      func(jobID string, call int) (iri.Job, bool)
	statusCallCountByID map[string]int
	viewOffsets         []int64
	tailLineRequests    []int64
	nextJobSeq          int
	nextTaskSeq         int
}

func newMockIRIServer() *mockIRIServer {
	return &mockIRIServer{
		scratchPath:         "/pscratch/sd/a/alice",
		whoamiUsername:      "alice",
		uploadedFiles:       make(map[string][]byte),
		remoteFiles:         make(map[string][]byte),
		jobs:                make(map[string]iri.Job),
		statusCallCountByID: make(map[string]int),
	}
}

func (s *mockIRIServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if auth := r.Header.Get("Authorization"); auth != "" {
		s.authHeaders = append(s.authHeaders, auth)
	}

	const prefix = "/api/v2/"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		http.NotFound(w, r)
		return
	}
	rel := strings.TrimPrefix(r.URL.Path, prefix)

	w.Header().Set("Content-Type", "application/json")

	switch {
	case rel == "compute/resources" && r.Method == http.MethodGet:
		s.operations = append(s.operations, "compute-resources")
		if s.computeErrStatus != 0 {
			w.WriteHeader(s.computeErrStatus)
			_ = json.NewEncoder(w).Encode(iri.Problem{Status: s.computeErrStatus, Title: "Service Unavailable"})
			return
		}
		_ = json.NewEncoder(w).Encode([]iri.Resource{
			{ID: "res-jobs-uuid", Name: "jobs", Group: "perlmutter", ResourceType: "compute"},
		})

	case rel == "filesystem/resources" && (r.Method == http.MethodPost || r.Method == http.MethodGet):
		s.operations = append(s.operations, "filesystem-resources")
		_ = json.NewEncoder(w).Encode([]iri.Resource{
			{ID: "res-scratch-uuid", Name: "scratch", Group: "perlmutter", ResourceType: "storage"},
			{ID: "res-cfs-uuid", Name: "cfs", Group: "global", ResourceType: "storage"},
		})

	case strings.HasPrefix(rel, "storage/locations/") && r.Method == http.MethodGet:
		s.operations = append(s.operations, "storage-locations")
		if s.storageNotImpl {
			w.WriteHeader(http.StatusNotImplemented)
			_ = json.NewEncoder(w).Encode(iri.Problem{Status: http.StatusNotImplemented, Title: "Not Implemented"})
			return
		}
		_ = json.NewEncoder(w).Encode([]iri.StorageInstance{
			{
				LogicalName: "scratch",
				Path:        s.scratchPath,
				Access:      iri.AccessPermissions{Read: true, Write: true, Execute: true},
			},
		})

	case rel == "account/whoami" && r.Method == http.MethodGet:
		s.operations = append(s.operations, "whoami")
		_ = json.NewEncoder(w).Encode(iri.WhoAmI{Username: s.whoamiUsername})

	case strings.HasPrefix(rel, "compute/job/") && r.Method == http.MethodPost:
		var spec iri.JobSpec
		if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(iri.Problem{Status: 400, Detail: err.Error()})
			return
		}
		s.operations = append(s.operations, "submit-job")
		s.submittedSpecs = append(s.submittedSpecs, spec)
		s.idempotencyKeys = append(s.idempotencyKeys, r.Header.Get("Idempotency-Key"))
		s.nextJobSeq++
		jobID := fmt.Sprintf("iri-job-%d", s.nextJobSeq)
		job := iri.Job{
			ID:      jobID,
			Status:  &iri.JobStatus{State: iri.JobStateQueued},
			JobSpec: &spec,
		}
		s.jobs[jobID] = job
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(job)

	case strings.HasPrefix(rel, "compute/status/") && r.Method == http.MethodGet:
		parts := strings.Split(strings.TrimPrefix(rel, "compute/status/"), "/")
		if len(parts) != 2 {
			http.NotFound(w, r)
			return
		}
		jobID := parts[1]
		s.statusCallCountByID[jobID]++
		call := s.statusCallCountByID[jobID]
		if s.statusCallback != nil {
			if job, ok := s.statusCallback(jobID, call); ok {
				_ = json.NewEncoder(w).Encode(job)
				return
			}
		}
		job, ok := s.jobs[jobID]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(iri.Problem{Status: 404, Title: "Job not found"})
			return
		}
		_ = json.NewEncoder(w).Encode(job)

	case strings.HasPrefix(rel, "compute/cancel/") && r.Method == http.MethodDelete:
		parts := strings.Split(strings.TrimPrefix(rel, "compute/cancel/"), "/")
		if len(parts) != 2 {
			http.NotFound(w, r)
			return
		}
		jobID := parts[1]
		s.operations = append(s.operations, "cancel-job")
		s.cancelledJobs = append(s.cancelledJobs, jobID)
		w.WriteHeader(http.StatusNoContent)

	case strings.HasPrefix(rel, "filesystem/mkdir/") && r.Method == http.MethodPost:
		var req struct {
			Path   string `json:"path"`
			Parent bool   `json:"parent"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.operations = append(s.operations, "mkdir:"+req.Path)
		s.mkdirPaths = append(s.mkdirPaths, req.Path)
		taskID := s.newTaskLocked(iri.TaskStatusCompleted, map[string]any{"output": "ok"})
		_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: taskID})

	case strings.HasPrefix(rel, "filesystem/upload/") && r.Method == http.MethodPost:
		remotePath := r.URL.Query().Get("path")
		if err := r.ParseMultipartForm(iri.MaxInlineTransferBytes + 1024); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f, _, err := r.FormFile("file")
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		data, _ := io.ReadAll(f)
		_ = f.Close()
		s.operations = append(s.operations, "upload:"+remotePath)
		s.uploadedFiles[remotePath] = data
		s.remoteFiles[remotePath] = data
		taskID := s.newTaskLocked(iri.TaskStatusCompleted, map[string]any{"output": "uploaded"})
		_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: taskID})

	case strings.HasPrefix(rel, "filesystem/download/") && r.Method == http.MethodPost:
		var req struct {
			Path string `json:"path"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.operations = append(s.operations, "download:"+req.Path)
		data, ok := s.remoteFiles[req.Path]
		if !ok {
			taskID := s.newTaskLocked(iri.TaskStatusFailed, map[string]any{"error": "No such file or directory"})
			_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: taskID})
			return
		}
		taskID := s.newTaskLocked(iri.TaskStatusCompleted, map[string]any{
			"is_binary": true,
			"output":    base64.StdEncoding.EncodeToString(data),
		})
		_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: taskID})

	case strings.HasPrefix(rel, "filesystem/view/") && r.Method == http.MethodPost:
		var req struct {
			Path   string `json:"path"`
			Offset int64  `json:"offset"`
			Size   int64  `json:"size"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.operations = append(s.operations, "view:"+req.Path)
		s.viewOffsets = append(s.viewOffsets, req.Offset)
		data, ok := s.remoteFiles[req.Path]
		if !ok {
			taskID := s.newTaskLocked(iri.TaskStatusCompleted, map[string]any{"error": "FileNotFoundError: No such file or directory"})
			_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: taskID})
			return
		}
		var slice []byte
		if req.Offset < int64(len(data)) {
			end := req.Offset + req.Size
			if end > int64(len(data)) {
				end = int64(len(data))
			}
			slice = data[req.Offset:end]
		}
		taskID := s.newTaskLocked(iri.TaskStatusCompleted, map[string]any{"output": string(slice)})
		_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: taskID})

	case strings.HasPrefix(rel, "filesystem/tail/") && r.Method == http.MethodPost:
		var req struct {
			Path  string `json:"path"`
			Lines *int64 `json:"lines"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.operations = append(s.operations, "tail:"+req.Path)
		if req.Lines != nil {
			s.tailLineRequests = append(s.tailLineRequests, *req.Lines)
		}
		data, ok := s.remoteFiles[req.Path]
		if !ok {
			taskID := s.newTaskLocked(iri.TaskStatusFailed, map[string]any{"error": "No such file or directory"})
			_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: taskID})
			return
		}
		out := data
		if req.Lines != nil {
			out = tailLinesBytes(data, *req.Lines)
		}
		taskID := s.newTaskLocked(iri.TaskStatusCompleted, map[string]any{"output": string(out)})
		_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: taskID})

	case strings.HasPrefix(rel, "filesystem/stat/") && r.Method == http.MethodPost:
		var req struct {
			Path string `json:"path"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.operations = append(s.operations, "stat:"+req.Path)
		data, ok := s.remoteFiles[req.Path]
		if !ok {
			taskID := s.newTaskLocked(iri.TaskStatusFailed, map[string]any{"error": "FileNotFoundError: No such file or directory"})
			_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: taskID})
			return
		}
		taskID := s.newTaskLocked(iri.TaskStatusCompleted, map[string]any{
			"output": map[string]any{
				"path": req.Path,
				"size": len(data),
				"mode": 0o100600,
			},
		})
		_ = json.NewEncoder(w).Encode(iri.TaskSubmitResponse{TaskID: taskID})

	case strings.HasPrefix(rel, "task/") && r.Method == http.MethodGet:
		taskID := strings.TrimPrefix(rel, "task/")
		task, ok := s.tasksLocked()[taskID]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(task)

	default:
		http.NotFound(w, r)
	}
}

var mockTaskStore = struct {
	mu    sync.Mutex
	tasks map[*mockIRIServer]map[string]iri.Task
}{
	tasks: make(map[*mockIRIServer]map[string]iri.Task),
}

func (s *mockIRIServer) tasksLocked() map[string]iri.Task {
	mockTaskStore.mu.Lock()
	defer mockTaskStore.mu.Unlock()
	m := mockTaskStore.tasks[s]
	if m == nil {
		m = make(map[string]iri.Task)
		mockTaskStore.tasks[s] = m
	}
	return m
}

func (s *mockIRIServer) newTaskLocked(status iri.TaskStatus, result map[string]any) string {
	s.nextTaskSeq++
	id := "task-" + strconv.Itoa(s.nextTaskSeq)
	s.tasksLocked()[id] = iri.Task{
		ID:     id,
		Status: status,
		Result: result,
	}
	return id
}

func newTestIRIProvider(t *testing.T, srv *mockIRIServer, extraCfg ...func(*ProviderConfig)) *NerscProvider {
	t.Helper()
	cfg := ProviderConfig{
		DefaultBackend: BackendIRI,
		IRIEndpoint:    "https://iri.test.local/api/v2",
		SFEndpoint:     "https://sfapi.test.local/api/v1.2",
		NodeName:       "perlmutter-vk",
		TokenResolver:  staticTokenResolver("iri-test-token"),
		IRIServiceOptions: []iri.ServiceOption{
			iri.WithHTTPClient(httpClientForHandler(srv)),
			iri.WithTaskPollBackoff(time.Millisecond, 5*time.Millisecond),
			iri.WithRetryBackoff(time.Millisecond, 5*time.Millisecond, 2),
		},
	}
	for _, fn := range extraCfg {
		fn(&cfg)
	}
	prov, err := NewNerscProviderWithConfig(cfg)
	if err != nil {
		t.Fatalf("NewNerscProviderWithConfig: %v", err)
	}
	prov.SetLogPollInterval(10 * time.Millisecond)
	return prov
}

func TestResolveDefaultBackend(t *testing.T) {
	tests := []struct {
		name        string
		rawBackend  string
		iriEndpoint string
		sfEndpoint  string
		want        BackendType
		wantErr     bool
	}{
		{name: "explicit iri", rawBackend: "iri", sfEndpoint: "https://api.nersc.gov/api/v1.2", want: BackendIRI},
		{name: "explicit IRI trimmed", rawBackend: "  IRI  ", want: BackendIRI},
		{name: "explicit sfapi", rawBackend: "sfapi", iriEndpoint: iri.DefaultEndpoint, want: BackendSFAPI},
		{name: "explicit SFAPI uppercase", rawBackend: "SFAPI", want: BackendSFAPI},
		{name: "invalid backend", rawBackend: "v1", wantErr: true},
		{name: "empty prefers IRI when iriEndpoint set", iriEndpoint: iri.DefaultEndpoint, sfEndpoint: DefaultSFAPIEndpoint, want: BackendIRI},
		{name: "empty falls back to SFAPI when only sfEndpoint set", sfEndpoint: DefaultSFAPIEndpoint, want: BackendSFAPI},
		{name: "empty defaults to IRI when both endpoints empty", want: BackendIRI},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ResolveDefaultBackend(tt.rawBackend, tt.iriEndpoint, tt.sfEndpoint)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("ResolveDefaultBackend returned error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("ResolveDefaultBackend = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNewNerscProviderWithConfigValidationAndPing(t *testing.T) {
	invalidCases := []struct {
		name string
		cfg  ProviderConfig
	}{
		{
			name: "missing token resolver",
			cfg:  ProviderConfig{DefaultBackend: BackendIRI},
		},
		{
			name: "invalid default backend",
			cfg:  ProviderConfig{DefaultBackend: "unknown", TokenResolver: staticTokenResolver("t")},
		},
		{
			name: "relative IRI endpoint",
			cfg:  ProviderConfig{DefaultBackend: BackendIRI, IRIEndpoint: "/api/v2", TokenResolver: staticTokenResolver("t")},
		},
		{
			name: "relative SFAPI endpoint",
			cfg:  ProviderConfig{DefaultBackend: BackendSFAPI, SFEndpoint: "/api/v1.2", TokenResolver: staticTokenResolver("t")},
		},
		{
			name: "unexpanded $SCRATCH in IRIScratchBase",
			cfg:  ProviderConfig{DefaultBackend: BackendIRI, IRIScratchBase: "$SCRATCH/vk", TokenResolver: staticTokenResolver("t")},
		},
		{
			name: "relative IRIScratchBase",
			cfg:  ProviderConfig{DefaultBackend: BackendIRI, IRIScratchBase: "relative/scratch", TokenResolver: staticTokenResolver("t")},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewNerscProviderWithConfig(tc.cfg); err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}

	// Verify Ping(ctx) on IRI backend queries ComputeResources and surfaces failures.
	srv := newMockIRIServer()
	prov := newTestIRIProvider(t, srv)
	if err := prov.Ping(context.Background()); err != nil {
		t.Fatalf("Ping(IRI healthy) returned error: %v", err)
	}

	srv.mu.Lock()
	srv.computeErrStatus = http.StatusServiceUnavailable
	srv.mu.Unlock()
	prov.IRIService().InvalidateResources()
	if err := prov.Ping(context.Background()); err == nil {
		t.Fatal("Ping(IRI 503) returned nil error, want error")
	}

	// Verify Ping(ctx) on SFAPI backend is a no-op.
	sfProv, err := NewNerscProvider(DefaultSFAPIEndpoint, "perlmutter-vk", staticTokenResolver("t"))
	if err != nil {
		t.Fatalf("NewNerscProvider: %v", err)
	}
	if err := sfProv.Ping(context.Background()); err != nil {
		t.Fatalf("Ping(SFAPI) returned error: %v", err)
	}
}

func TestCreatePodRejectsInvalidBackendAnnotation(t *testing.T) {
	srv := newMockIRIServer()
	prov := newTestIRIProvider(t, srv)
	pod := testPod()
	pod.Annotations[AnnotationBackend] = "pbs"

	err := prov.CreatePod(context.Background(), pod)
	if err == nil || !strings.Contains(err.Error(), AnnotationBackend) {
		t.Fatalf("error = %v, want invalid %s error", err, AnnotationBackend)
	}
}

func TestDualBackendCoexistenceSideBySide(t *testing.T) {
	iriSrv := newMockIRIServer()
	sfFake := &fakeJobClient{
		submitJobID: "sf-job-99",
		statusByJob: map[string]string{"sf-job-99": "running"},
		logsByJob:   map[string]string{"sf-job-99": "sfapi log output\n"},
	}

	k8s := fake.NewSimpleClientset(
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "iri-creds", Namespace: "default"},
			Data:       map[string][]byte{"bearer_token": []byte("iri-secret-tok")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "sf-creds", Namespace: "default"},
			Data:       map[string][]byte{"bearer_token": []byte("sf-secret-tok")},
		},
	)

	prov := newTestIRIProvider(t, iriSrv, func(cfg *ProviderConfig) {
		cfg.TokenResolver = NewSecretTokenResolver(k8s.CoreV1())
	})
	prov.sfClientFactory = func(token string) jobClient {
		sfFake.mu.Lock()
		sfFake.clientTokens = append(sfFake.clientTokens, token)
		sfFake.mu.Unlock()
		return sfFake
	}

	iriPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "alpha-iri",
			Namespace: "default",
			UID:       types.UID("uid-iri-123"),
			Annotations: map[string]string{
				annotationSlurmAccount:            "m1234",
				annotationIRICredentialSecretName: "iri-creds",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:    "main",
				Image:   "registry.example.com/iri-app:v1",
				Command: []string{"echo", "iri"},
			}},
		},
	}

	sfPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "beta-sfapi",
			Namespace: "default",
			Annotations: map[string]string{
				AnnotationBackend:              string(BackendSFAPI),
				annotationSlurmAccount:         "m5678",
				annotationCredentialSecretName: "sf-creds",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:    "main",
				Image:   "registry.example.com/sf-app:v1",
				Command: []string{"echo", "sf"},
			}},
		},
	}

	if err := prov.CreatePod(context.Background(), iriPod); err != nil {
		t.Fatalf("CreatePod(iriPod): %v", err)
	}
	if err := prov.CreatePod(context.Background(), sfPod); err != nil {
		t.Fatalf("CreatePod(sfPod): %v", err)
	}

	iriSrv.mu.Lock()
	iriSrv.jobs["iri-job-1"] = iri.Job{
		ID:     "iri-job-1",
		Status: &iri.JobStatus{State: iri.JobStateActive},
	}
	iriSrv.remoteFiles["/pscratch/sd/a/alice/vk-provider-nersc/alpha-iri/alpha-iri.out"] = []byte("iri log output\n")
	iriSrv.mu.Unlock()

	pods, err := prov.GetPods(context.Background())
	if err != nil {
		t.Fatalf("GetPods: %v", err)
	}
	if len(pods) != 2 {
		t.Fatalf("GetPods count = %d, want 2", len(pods))
	}
	if pods[0].Name != "alpha-iri" || pods[0].Status.Phase != corev1.PodRunning {
		t.Fatalf("pods[0] = %s (%s), want alpha-iri (Running)", pods[0].Name, pods[0].Status.Phase)
	}
	if pods[1].Name != "beta-sfapi" || pods[1].Status.Phase != corev1.PodRunning {
		t.Fatalf("pods[1] = %s (%s), want beta-sfapi (Running)", pods[1].Name, pods[1].Status.Phase)
	}

	iriLogsRC, err := prov.GetPodLogs(context.Background(), "default", "alpha-iri", "main", nil)
	if err != nil {
		t.Fatalf("GetPodLogs(alpha-iri): %v", err)
	}
	iriLogs, _ := io.ReadAll(iriLogsRC)
	_ = iriLogsRC.Close()
	if string(iriLogs) != "iri log output\n" {
		t.Fatalf("iri logs = %q, want %q", string(iriLogs), "iri log output\n")
	}

	sfLogsRC, err := prov.GetPodLogs(context.Background(), "default", "beta-sfapi", "main", nil)
	if err != nil {
		t.Fatalf("GetPodLogs(beta-sfapi): %v", err)
	}
	sfLogs, _ := io.ReadAll(sfLogsRC)
	_ = sfLogsRC.Close()
	if string(sfLogs) != "sfapi log output\n" {
		t.Fatalf("sf logs = %q, want %q", string(sfLogs), "sfapi log output\n")
	}

	if err := prov.DeletePod(context.Background(), iriPod); err != nil {
		t.Fatalf("DeletePod(iriPod): %v", err)
	}
	if err := prov.DeletePod(context.Background(), sfPod); err != nil {
		t.Fatalf("DeletePod(sfPod): %v", err)
	}

	iriSrv.mu.Lock()
	cancelledIRI := slices.Clone(iriSrv.cancelledJobs)
	authHeaders := slices.Clone(iriSrv.authHeaders)
	iriSrv.mu.Unlock()
	if !slices.Equal(cancelledIRI, []string{"iri-job-1"}) {
		t.Fatalf("IRI cancelledJobs = %+v, want [iri-job-1]", cancelledIRI)
	}
	if !slices.Contains(authHeaders, "Bearer iri-secret-tok") {
		t.Fatalf("IRI authHeaders = %+v, want Bearer iri-secret-tok", authHeaders)
	}
	if !slices.Equal(sfFake.cancelledIDs, []string{"sf-job-99"}) {
		t.Fatalf("SFAPI cancelledIDs = %+v, want [sf-job-99]", sfFake.cancelledIDs)
	}
	if !slices.Contains(sfFake.clientTokens, "sf-secret-tok") {
		t.Fatalf("SFAPI tokens = %+v, want sf-secret-tok", sfFake.clientTokens)
	}
}

func TestIRIScratchResolutionMkdirOrderAndIdempotencyKey(t *testing.T) {
	t.Run("storage locations discovery with UID idempotency key", func(t *testing.T) {
		srv := newMockIRIServer()
		srv.scratchPath = "/pscratch/sd/a/alice"
		prov := newTestIRIProvider(t, srv)

		pod := testPod()
		pod.UID = types.UID("pod-uid-abc-123")
		if err := prov.CreatePod(context.Background(), pod); err != nil {
			t.Fatalf("CreatePod: %v", err)
		}

		srv.mu.Lock()
		defer srv.mu.Unlock()

		wantWorkdir := "/pscratch/sd/a/alice/vk-provider-nersc/demo"
		mkdirIdx := slices.Index(srv.operations, "mkdir:"+wantWorkdir)
		submitIdx := slices.Index(srv.operations, "submit-job")
		if mkdirIdx == -1 || submitIdx == -1 || mkdirIdx >= submitIdx {
			t.Fatalf("operations = %v; expected mkdir before submit-job", srv.operations)
		}
		if len(srv.submittedSpecs) != 1 {
			t.Fatalf("submittedSpecs = %d, want 1", len(srv.submittedSpecs))
		}
		spec := srv.submittedSpecs[0]
		if spec.Directory != wantWorkdir {
			t.Fatalf("JobSpec.Directory = %q, want %q", spec.Directory, wantWorkdir)
		}
		if spec.StdoutPath != wantWorkdir+"/demo.out" {
			t.Fatalf("JobSpec.StdoutPath = %q, want %q", spec.StdoutPath, wantWorkdir+"/demo.out")
		}
		if srv.idempotencyKeys[0] != "pod-uid-abc-123" {
			t.Fatalf("Idempotency-Key = %q, want pod-uid-abc-123", srv.idempotencyKeys[0])
		}
	})

	t.Run("whoami fallback on 501 with $SCRATCH custom suffix and fallback idempotency key", func(t *testing.T) {
		srv := newMockIRIServer()
		srv.storageNotImpl = true
		srv.whoamiUsername = "bob"
		prov := newTestIRIProvider(t, srv)

		pod := testPod()
		pod.Annotations[annotationIRIScratchBase] = "${SCRATCH}/my-runs"
		if err := prov.CreatePod(context.Background(), pod); err != nil {
			t.Fatalf("CreatePod: %v", err)
		}

		srv.mu.Lock()
		defer srv.mu.Unlock()

		wantWorkdir := "/pscratch/sd/b/bob/my-runs/demo"
		if !slices.Contains(srv.operations, "whoami") {
			t.Fatalf("operations = %v, expected whoami fallback", srv.operations)
		}
		if srv.submittedSpecs[0].Directory != wantWorkdir {
			t.Fatalf("JobSpec.Directory = %q, want %q", srv.submittedSpecs[0].Directory, wantWorkdir)
		}
		if srv.idempotencyKeys[0] != "vk-nersc:default/demo" {
			t.Fatalf("Idempotency-Key = %q, want vk-nersc:default/demo", srv.idempotencyKeys[0])
		}
	})

	t.Run("IRI_SCRATCH_BASE override skips remote scratch discovery", func(t *testing.T) {
		srv := newMockIRIServer()
		prov := newTestIRIProvider(t, srv, func(cfg *ProviderConfig) {
			cfg.IRIScratchBase = "/pscratch/sd/c/carol/override-base"
		})

		pod := testPod()
		if err := prov.CreatePod(context.Background(), pod); err != nil {
			t.Fatalf("CreatePod: %v", err)
		}

		srv.mu.Lock()
		defer srv.mu.Unlock()
		if slices.Contains(srv.operations, "storage-locations") || slices.Contains(srv.operations, "whoami") {
			t.Fatalf("operations = %v; expected IRI_SCRATCH_BASE to skip discovery", srv.operations)
		}
		if got := srv.submittedSpecs[0].Directory; got != "/pscratch/sd/c/carol/override-base/demo" {
			t.Fatalf("JobSpec.Directory = %q", got)
		}
	})
}

func TestIRINonZeroExitCodeMapsToPodFailedWithContainerExitCode(t *testing.T) {
	srv := newMockIRIServer()
	prov := newTestIRIProvider(t, srv)

	pod := testPod()
	if err := prov.CreatePod(context.Background(), pod); err != nil {
		t.Fatalf("CreatePod: %v", err)
	}

	exit42 := 42
	srv.mu.Lock()
	srv.jobs["iri-job-1"] = iri.Job{
		ID: "iri-job-1",
		Status: &iri.JobStatus{
			State:    iri.JobStateCompleted,
			ExitCode: &exit42,
			Message:  "slurmstepd: error: Detected 1 oom_kill event",
		},
	}
	srv.mu.Unlock()

	status, err := prov.GetPodStatus(context.Background(), pod.Namespace, pod.Name)
	if err != nil {
		t.Fatalf("GetPodStatus: %v", err)
	}
	if status.Phase != corev1.PodFailed {
		t.Fatalf("Phase = %s, want Failed", status.Phase)
	}
	if !strings.Contains(status.Message, "oom_kill") {
		t.Fatalf("status.Message = %q, want oom_kill message", status.Message)
	}
	if len(status.ContainerStatuses) != 1 || status.ContainerStatuses[0].State.Terminated == nil {
		t.Fatalf("ContainerStatuses = %+v, want Terminated state", status.ContainerStatuses)
	}
	term := status.ContainerStatuses[0].State.Terminated
	if term.ExitCode != 42 {
		t.Fatalf("Terminated.ExitCode = %d, want 42", term.ExitCode)
	}
	if !strings.Contains(term.Message, "oom_kill") {
		t.Fatalf("Terminated.Message = %q, want oom_kill message", term.Message)
	}
}

func TestIRIInlineStagingAndSizeEnforcement(t *testing.T) {
	t.Run("transferMode=iri stages input and output <= 5 MiB", func(t *testing.T) {
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, "config.json"), []byte(`{"epochs":10}`), 0o600); err != nil {
			t.Fatal(err)
		}

		srv := newMockIRIServer()
		prov := newTestIRIProvider(t, srv, func(cfg *ProviderConfig) {
			cfg.IRITransferLocalRoot = root
		})

		pod := testPod()
		pod.Annotations[annotationIRITransferMode] = "iri"
		pod.Annotations[annotationIRIInputSource] = "config.json"
		pod.Annotations[annotationIRIInputVolume] = "input"
		pod.Annotations[annotationIRIStageOut] = "true"
		pod.Annotations[annotationIRIOutputDest] = "results/metrics.json"
		pod.Annotations[annotationIRIOutputVolume] = "output"
		pod.Spec.Volumes = []corev1.Volume{{Name: "input"}, {Name: "output"}}
		pod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{
			{Name: "input", MountPath: "/in", ReadOnly: true},
			{Name: "output", MountPath: "/out"},
		}

		if err := prov.CreatePod(context.Background(), pod); err != nil {
			t.Fatalf("CreatePod: %v", err)
		}

		wantRemoteIn := "/pscratch/sd/a/alice/vk-provider-nersc/demo/input/config.json"
		wantRemoteOut := "/pscratch/sd/a/alice/vk-provider-nersc/demo/output/metrics.json"

		srv.mu.Lock()
		if got := string(srv.uploadedFiles[wantRemoteIn]); got != `{"epochs":10}` {
			srv.mu.Unlock()
			t.Fatalf("uploaded content = %q", got)
		}
		exit0 := 0
		srv.remoteFiles[wantRemoteOut] = []byte(`{"loss":0.01}`)
		srv.jobs["iri-job-1"] = iri.Job{
			ID:     "iri-job-1",
			Status: &iri.JobStatus{State: iri.JobStateCompleted, ExitCode: &exit0},
		}
		srv.mu.Unlock()

		status, err := prov.GetPodStatus(context.Background(), pod.Namespace, pod.Name)
		if err != nil {
			t.Fatalf("GetPodStatus: %v", err)
		}
		if status.Phase != corev1.PodSucceeded || status.Reason != "StageOutComplete" {
			t.Fatalf("status = %s/%s, want Succeeded/StageOutComplete", status.Phase, status.Reason)
		}
		stagedData, err := os.ReadFile(filepath.Join(root, "results", "metrics.json"))
		if err != nil {
			t.Fatalf("read staged output: %v", err)
		}
		if string(stagedData) != `{"loss":0.01}` {
			t.Fatalf("staged output = %q", string(stagedData))
		}
	})

	t.Run("transferMode=sfapi aliases to IRI inline staging on IRI backend with SFAPI_TRANSFER_LOCAL_ROOT fallback", func(t *testing.T) {
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, "seed.txt"), []byte("42"), 0o600); err != nil {
			t.Fatal(err)
		}

		srv := newMockIRIServer()
		prov := newTestIRIProvider(t, srv, func(cfg *ProviderConfig) {
			cfg.SFAPITransferLocalRoot = root
		})

		pod := testPod()
		pod.Annotations[annotationTransferMode] = "sfapi"
		pod.Annotations[annotationInputSource] = "seed.txt"
		pod.Spec.Volumes = []corev1.Volume{{Name: "data"}}

		if err := prov.CreatePod(context.Background(), pod); err != nil {
			t.Fatalf("CreatePod: %v", err)
		}

		srv.mu.Lock()
		got := string(srv.uploadedFiles["/pscratch/sd/a/alice/vk-provider-nersc/demo/data/seed.txt"])
		srv.mu.Unlock()
		if got != "42" {
			t.Fatalf("uploaded seed = %q, want 42", got)
		}
	})

	t.Run("rejects file > 5 MiB before upload", func(t *testing.T) {
		root := t.TempDir()
		oversized := bytes.Repeat([]byte("a"), int(iri.MaxInlineTransferBytes)+1)
		if err := os.WriteFile(filepath.Join(root, "big.bin"), oversized, 0o600); err != nil {
			t.Fatal(err)
		}

		srv := newMockIRIServer()
		prov := newTestIRIProvider(t, srv, func(cfg *ProviderConfig) {
			cfg.IRITransferLocalRoot = root
		})

		pod := testPod()
		pod.Annotations[annotationIRITransferMode] = "iri"
		pod.Annotations[annotationIRIInputSource] = "big.bin"

		err := prov.CreatePod(context.Background(), pod)
		if err == nil || !strings.Contains(err.Error(), "5 MiB") {
			t.Fatalf("error = %v, want 5 MiB limit error", err)
		}
		srv.mu.Lock()
		uploads := len(srv.uploadedFiles)
		submits := len(srv.submittedSpecs)
		srv.mu.Unlock()
		if uploads != 0 || submits != 0 {
			t.Fatalf("uploads=%d submits=%d, want 0/0", uploads, submits)
		}
	})

	t.Run("rejects transferMode=iri on SFAPI backend", func(t *testing.T) {
		client := &fakeJobClient{submitJobID: "job-1"}
		prov := newTestProvider(client)
		pod := testPod()
		pod.Annotations[annotationIRITransferMode] = "iri"
		pod.Annotations[annotationIRIInputSource] = "small.txt"

		err := prov.CreatePod(context.Background(), pod)
		if err == nil || !strings.Contains(err.Error(), `transferMode="iri" requires backend "iri"`) {
			t.Fatalf("error = %v, want transferMode=iri backend error", err)
		}
	})
}

func TestIRIComputeWithGlobusStaging(t *testing.T) {
	srv := newMockIRIServer()
	var ops []string
	globusClient := &fakeGlobusClient{
		operations: &ops,
		transferID: "globus-tx-1",
		taskResults: map[string][]globusapi.Task{
			"globus-tx-1": {{TaskID: "globus-tx-1", Status: "SUCCEEDED"}},
		},
	}

	prov := newTestIRIProvider(t, srv, func(cfg *ProviderConfig) {
		cfg.GlobusClientResolver = staticGlobusClientResolver{client: globusClient}
	})

	pod := testPod()
	pod.Annotations[annotationGlobusCredentialSecretName] = "globus-creds"
	pod.Annotations[annotationGlobusStagingCollectionID] = testStagingCollectionID
	pod.Annotations[annotationGlobusInputSource] = "globus://" + testSourceCollectionID + "/cfs/input"
	pod.Annotations[annotationIRIInputVolume] = "in"
	pod.Annotations[annotationIRIStageOut] = "true"
	pod.Annotations[annotationGlobusOutputDest] = "globus://" + testDestinationCollectionID + "/cfs/output"
	pod.Annotations[annotationIRIOutputVolume] = "out"
	pod.Spec.Volumes = []corev1.Volume{{Name: "in"}, {Name: "out"}}
	pod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{
		{Name: "in", MountPath: "/mnt/in"},
		{Name: "out", MountPath: "/mnt/out"},
	}

	if err := prov.CreatePod(context.Background(), pod); err != nil {
		t.Fatalf("CreatePod: %v", err)
	}

	exit0 := 0
	srv.mu.Lock()
	srv.jobs["iri-job-1"] = iri.Job{
		ID:     "iri-job-1",
		Status: &iri.JobStatus{State: iri.JobStateCompleted, ExitCode: &exit0},
	}
	srv.mu.Unlock()

	status, err := prov.GetPodStatus(context.Background(), pod.Namespace, pod.Name)
	if err != nil {
		t.Fatalf("GetPodStatus: %v", err)
	}
	if status.Phase != corev1.PodSucceeded || status.Reason != "StageOutComplete" {
		t.Fatalf("status = %s/%s, want Succeeded/StageOutComplete", status.Phase, status.Reason)
	}
	if len(globusClient.requests) != 2 {
		t.Fatalf("Globus transfer count = %d, want 2 (stage-in and stage-out)", len(globusClient.requests))
	}
	if got := globusClient.requests[0].DestinationPath; got != "/pscratch/sd/a/alice/vk-provider-nersc/demo/in" {
		t.Fatalf("stage-in DestinationPath = %q", got)
	}
	if got := globusClient.requests[1].SourcePath; got != "/pscratch/sd/a/alice/vk-provider-nersc/demo/out" {
		t.Fatalf("stage-out SourcePath = %q", got)
	}
}

func TestIRIGetPodLogsTailViewAndIncrementalStreaming(t *testing.T) {
	srv := newMockIRIServer()
	prov := newTestIRIProvider(t, srv)

	pod := testPod()
	if err := prov.CreatePod(context.Background(), pod); err != nil {
		t.Fatalf("CreatePod: %v", err)
	}

	logPath := "/pscratch/sd/a/alice/vk-provider-nersc/demo/demo.out"

	// 1. While pending and stdout file does not exist yet, GetPodLogs returns empty string without error.
	tailLines := int64(2)
	pendingRC, err := prov.GetPodLogs(context.Background(), pod.Namespace, pod.Name, "main", &corev1.PodLogOptions{
		TailLines: &tailLines,
	})
	if err != nil {
		t.Fatalf("GetPodLogs(pending, TailLines): %v", err)
	}
	pendingData, _ := io.ReadAll(pendingRC)
	_ = pendingRC.Close()
	if string(pendingData) != "" {
		t.Fatalf("pending logs = %q, want empty", string(pendingData))
	}

	// 2. Populate log file and test TailLines (/filesystem/tail) and ViewFile (/filesystem/view + LimitBytes).
	srv.mu.Lock()
	srv.remoteFiles[logPath] = []byte("line-1\nline-2\nline-3\n")
	srv.jobs["iri-job-1"] = iri.Job{
		ID:     "iri-job-1",
		Status: &iri.JobStatus{State: iri.JobStateActive},
	}
	srv.mu.Unlock()

	tailRC, err := prov.GetPodLogs(context.Background(), pod.Namespace, pod.Name, "main", &corev1.PodLogOptions{
		TailLines: &tailLines,
	})
	if err != nil {
		t.Fatalf("GetPodLogs(TailLines=2): %v", err)
	}
	tailData, _ := io.ReadAll(tailRC)
	_ = tailRC.Close()
	if string(tailData) != "line-2\nline-3\n" {
		t.Fatalf("tail logs = %q, want %q", string(tailData), "line-2\nline-3\n")
	}

	limit := int64(6)
	viewRC, err := prov.GetPodLogs(context.Background(), pod.Namespace, pod.Name, "main", &corev1.PodLogOptions{
		LimitBytes: &limit,
	})
	if err != nil {
		t.Fatalf("GetPodLogs(LimitBytes=6): %v", err)
	}
	viewData, _ := io.ReadAll(viewRC)
	_ = viewRC.Close()
	if string(viewData) != "line-1" {
		t.Fatalf("limited view logs = %q, want %q", string(viewData), "line-1")
	}

	// 3. Incremental streaming (Follow=true) across queued -> active (missing file) -> active (part1) -> active (part1+part2) -> completed (part1+part2+part3).
	streamPod := testPod()
	streamPod.Name = "streamer"
	if err := prov.CreatePod(context.Background(), streamPod); err != nil {
		t.Fatalf("CreatePod(streamer): %v", err)
	}
	streamJobID := "iri-job-2"
	streamLogPath := "/pscratch/sd/a/alice/vk-provider-nersc/streamer/streamer.out"

	srv.mu.Lock()
	srv.viewOffsets = nil
	exit0 := 0
	srv.statusCallback = func(jobID string, call int) (iri.Job, bool) {
		if jobID != streamJobID {
			return iri.Job{}, false
		}
		switch call {
		case 1:
			return iri.Job{ID: jobID, Status: &iri.JobStatus{State: iri.JobStateQueued}}, true
		case 2:
			// Active, but stdout file not created yet!
			return iri.Job{ID: jobID, Status: &iri.JobStatus{State: iri.JobStateActive}}, true
		case 3:
			srv.remoteFiles[streamLogPath] = []byte("chunk-1\n")
			return iri.Job{ID: jobID, Status: &iri.JobStatus{State: iri.JobStateActive}}, true
		case 4:
			srv.remoteFiles[streamLogPath] = []byte("chunk-1\nchunk-2\n")
			return iri.Job{ID: jobID, Status: &iri.JobStatus{State: iri.JobStateActive}}, true
		default:
			srv.remoteFiles[streamLogPath] = []byte("chunk-1\nchunk-2\nchunk-3\n")
			return iri.Job{ID: jobID, Status: &iri.JobStatus{State: iri.JobStateCompleted, ExitCode: &exit0}}, true
		}
	}
	srv.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	followRC, err := prov.GetPodLogs(ctx, streamPod.Namespace, streamPod.Name, "main", &corev1.PodLogOptions{Follow: true})
	if err != nil {
		t.Fatalf("GetPodLogs(Follow=true): %v", err)
	}
	defer followRC.Close()

	streamed, err := io.ReadAll(followRC)
	if err != nil {
		t.Fatalf("read streamed logs: %v", err)
	}
	wantStreamed := "chunk-1\nchunk-2\nchunk-3\n"
	if string(streamed) != wantStreamed {
		t.Fatalf("streamed logs = %q, want %q", string(streamed), wantStreamed)
	}

	srv.mu.Lock()
	offsets := slices.Clone(srv.viewOffsets)
	srv.mu.Unlock()
	for _, wantOff := range []int64{0, 8, 16} {
		if !slices.Contains(offsets, wantOff) {
			t.Fatalf("viewOffsets = %v, expected incremental offset %d", offsets, wantOff)
		}
	}
}

func TestLocalTransferSymlinkEscapeRejectedStageInAndStageOut(t *testing.T) {
	outsideDir := t.TempDir()
	outsideSecret := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(outsideSecret, []byte("sensitive-host-data"), 0o600); err != nil {
		t.Fatal(err)
	}
	outsideOverwriteTarget := filepath.Join(outsideDir, "overwrite.txt")
	if err := os.WriteFile(outsideOverwriteTarget, []byte("original-content"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("IRI stage-in rejects leaf symlinks and symlinked directories", func(t *testing.T) {
		root := t.TempDir()
		insideReal := filepath.Join(root, "real.txt")
		if err := os.WriteFile(insideReal, []byte("ok"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outsideSecret, filepath.Join(root, "escape-link.txt")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(insideReal, filepath.Join(root, "inside-link.txt")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outsideDir, filepath.Join(root, "escape-dir")); err != nil {
			t.Fatal(err)
		}

		srv := newMockIRIServer()
		prov := newTestIRIProvider(t, srv, func(cfg *ProviderConfig) {
			cfg.IRITransferLocalRoot = root
		})

		for _, inputRel := range []string{"escape-link.txt", "inside-link.txt", "escape-dir/secret.txt"} {
			pod := testPod()
			pod.Name = "in-" + strings.ReplaceAll(inputRel, "/", "-")
			pod.Annotations[annotationIRITransferMode] = "iri"
			pod.Annotations[annotationIRIInputSource] = inputRel

			if err := prov.CreatePod(context.Background(), pod); err == nil {
				t.Fatalf("CreatePod(inputSource=%q) succeeded, want symlink rejection", inputRel)
			}
		}

		srv.mu.Lock()
		uploads := len(srv.uploadedFiles)
		srv.mu.Unlock()
		if uploads != 0 {
			t.Fatalf("uploadedFiles = %d, want 0", uploads)
		}
	})

	t.Run("SFAPI stage-in rejects leaf symlinks and symlinked directories", func(t *testing.T) {
		root := t.TempDir()
		if err := os.Symlink(outsideSecret, filepath.Join(root, "escape-link.txt")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outsideDir, filepath.Join(root, "escape-dir")); err != nil {
			t.Fatal(err)
		}

		client := &fakeJobClient{submitJobID: "sf-1"}
		prov := newTestProvider(client)
		prov.SetLocalTransferRoot(root)

		for _, inputRel := range []string{"escape-link.txt", "escape-dir/secret.txt"} {
			pod := testPod()
			pod.Name = "sfin-" + strings.ReplaceAll(inputRel, "/", "-")
			pod.Annotations[annotationTransferMode] = "sfapi"
			pod.Annotations[annotationScratchBase] = "/pscratch/sd/a/alice/vk-provider-nersc"
			pod.Annotations[annotationInputSource] = inputRel
			if err := prov.CreatePod(context.Background(), pod); err == nil {
				t.Fatalf("SFAPI CreatePod(inputSource=%q) succeeded, want symlink rejection", inputRel)
			}
		}
		if len(client.uploadReqs) != 0 {
			t.Fatalf("SFAPI uploadReqs = %d, want 0", len(client.uploadReqs))
		}
	})

	t.Run("IRI and SFAPI stage-out reject existing/dangling symlinks and symlinked parent dirs", func(t *testing.T) {
		root := t.TempDir()
		if err := os.Symlink(outsideOverwriteTarget, filepath.Join(root, "existing-link.txt")); err != nil {
			t.Fatal(err)
		}
		danglingTarget := filepath.Join(outsideDir, "dangling-created.txt")
		if err := os.Symlink(danglingTarget, filepath.Join(root, "dangling-link.txt")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outsideDir, filepath.Join(root, "escape-out-dir")); err != nil {
			t.Fatal(err)
		}

		srv := newMockIRIServer()
		prov := newTestIRIProvider(t, srv, func(cfg *ProviderConfig) {
			cfg.IRITransferLocalRoot = root
		})

		exit0 := 0
		for i, outRel := range []string{"existing-link.txt", "dangling-link.txt", "escape-out-dir/pwned.txt"} {
			pod := testPod()
			pod.Name = fmt.Sprintf("out-iri-%d", i+1)
			pod.Annotations[annotationIRITransferMode] = "iri"
			pod.Annotations[annotationIRIStageOut] = "true"
			pod.Annotations[annotationIRIOutputDest] = outRel
			if err := prov.CreatePod(context.Background(), pod); err != nil {
				t.Fatalf("CreatePod(%s): %v", pod.Name, err)
			}
			jobID := fmt.Sprintf("iri-job-%d", i+1)
			remoteOut := fmt.Sprintf("/pscratch/sd/a/alice/vk-provider-nersc/%s/%s", pod.Name, filepath.Base(outRel))
			srv.mu.Lock()
			srv.remoteFiles[remoteOut] = []byte("attacker-controlled")
			srv.jobs[jobID] = iri.Job{ID: jobID, Status: &iri.JobStatus{State: iri.JobStateCompleted, ExitCode: &exit0}}
			srv.mu.Unlock()

			st, err := prov.GetPodStatus(context.Background(), pod.Namespace, pod.Name)
			if err != nil {
				t.Fatalf("GetPodStatus(%s): %v", pod.Name, err)
			}
			if st.Phase != corev1.PodFailed || st.Reason != "StageOutFailed" {
				t.Fatalf("pod %s status = %s/%s (%s), want Failed/StageOutFailed", pod.Name, st.Phase, st.Reason, st.Message)
			}
		}

		// Also verify SFAPI stage-out rejects symlink escape.
		sfClient := &fakeJobClient{
			submitJobID: "sf-out-1",
			statusByJob: map[string]string{"sf-out-1": "completed"},
			downloadFiles: map[string][]byte{
				"/pscratch/sd/a/alice/vk-provider-nersc/sf-out/existing-link.txt": []byte("attacker-controlled"),
			},
		}
		sfProv := newTestProvider(sfClient)
		sfProv.SetLocalTransferRoot(root)
		sfPod := testPod()
		sfPod.Name = "sf-out"
		sfPod.Annotations[annotationTransferMode] = "sfapi"
		sfPod.Annotations[annotationScratchBase] = "/pscratch/sd/a/alice/vk-provider-nersc"
		sfPod.Annotations[annotationStageOut] = "true"
		sfPod.Annotations[annotationOutputDest] = "existing-link.txt"
		if err := sfProv.CreatePod(context.Background(), sfPod); err != nil {
			t.Fatalf("SFAPI CreatePod: %v", err)
		}
		sfSt, err := sfProv.GetPodStatus(context.Background(), sfPod.Namespace, sfPod.Name)
		if err != nil {
			t.Fatalf("SFAPI GetPodStatus: %v", err)
		}
		if sfSt.Phase != corev1.PodFailed || sfSt.Reason != "StageOutFailed" {
			t.Fatalf("SFAPI status = %s/%s, want Failed/StageOutFailed", sfSt.Phase, sfSt.Reason)
		}

		// Ensure outside files were neither overwritten nor created.
		gotExisting, err := os.ReadFile(outsideOverwriteTarget)
		if err != nil || string(gotExisting) != "original-content" {
			t.Fatalf("outsideOverwriteTarget = (%q, %v), want unchanged original-content", string(gotExisting), err)
		}
		if _, err := os.Lstat(danglingTarget); !os.IsNotExist(err) {
			t.Fatalf("danglingTarget should not exist, got err=%v", err)
		}
		if _, err := os.Lstat(filepath.Join(outsideDir, "pwned.txt")); !os.IsNotExist(err) {
			t.Fatalf("outside pwned.txt should not exist, got err=%v", err)
		}
	})

	t.Run("stage-out succeeds when local root directory does not exist yet", func(t *testing.T) {
		nonExistentRoot := filepath.Join(t.TempDir(), "fresh-root", "staging")
		srv := newMockIRIServer()
		prov := newTestIRIProvider(t, srv, func(cfg *ProviderConfig) {
			cfg.IRITransferLocalRoot = nonExistentRoot
		})

		pod := testPod()
		pod.Annotations[annotationIRITransferMode] = "iri"
		pod.Annotations[annotationIRIStageOut] = "true"
		pod.Annotations[annotationIRIOutputDest] = "sub/result.json"
		if err := prov.CreatePod(context.Background(), pod); err != nil {
			t.Fatalf("CreatePod: %v", err)
		}

		exit0 := 0
		srv.mu.Lock()
		srv.remoteFiles["/pscratch/sd/a/alice/vk-provider-nersc/demo/result.json"] = []byte(`{"ok":true}`)
		srv.jobs["iri-job-1"] = iri.Job{ID: "iri-job-1", Status: &iri.JobStatus{State: iri.JobStateCompleted, ExitCode: &exit0}}
		srv.mu.Unlock()

		st, err := prov.GetPodStatus(context.Background(), pod.Namespace, pod.Name)
		if err != nil {
			t.Fatalf("GetPodStatus: %v", err)
		}
		if st.Phase != corev1.PodSucceeded || st.Reason != "StageOutComplete" {
			t.Fatalf("status = %s/%s (%s), want Succeeded/StageOutComplete", st.Phase, st.Reason, st.Message)
		}
		got, err := os.ReadFile(filepath.Join(nonExistentRoot, "sub", "result.json"))
		if err != nil || string(got) != `{"ok":true}` {
			t.Fatalf("staged file = (%q, %v)", string(got), err)
		}
	})
}

type blockingGlobusClient struct {
	mu           sync.Mutex
	startCount   int
	enteredStart chan struct{}
	releaseStart chan struct{}
	enteredOnce  sync.Once
}

func (b *blockingGlobusClient) StartTransfer(ctx context.Context, req globusapi.TransferRequest) (string, error) {
	b.mu.Lock()
	b.startCount++
	b.mu.Unlock()
	b.enteredOnce.Do(func() {
		close(b.enteredStart)
	})
	<-b.releaseStart
	return "globus-tx-once", nil
}

func (b *blockingGlobusClient) GetTask(ctx context.Context, transferID string) (globusapi.Task, error) {
	return globusapi.Task{TaskID: transferID, Status: "SUCCEEDED"}, nil
}

func TestReconcileStageOutConcurrentCallsAvoidDuplicateTransfers(t *testing.T) {
	t.Run("concurrent IRI inline DownloadFile invoked once", func(t *testing.T) {
		root := t.TempDir()
		srv := newMockIRIServer()

		enteredDownload := make(chan struct{})
		releaseDownload := make(chan struct{})
		var enteredOnce sync.Once

		hc := &http.Client{
			Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				if err := req.Context().Err(); err != nil {
					return nil, err
				}
				if strings.Contains(req.URL.Path, "/filesystem/download/") {
					enteredOnce.Do(func() {
						close(enteredDownload)
					})
					<-releaseDownload
				}
				rec := httptest.NewRecorder()
				srv.ServeHTTP(rec, req)
				return rec.Result(), nil
			}),
		}

		prov := newTestIRIProvider(t, srv, func(cfg *ProviderConfig) {
			cfg.IRITransferLocalRoot = root
			cfg.IRIServiceOptions = []iri.ServiceOption{
				iri.WithHTTPClient(hc),
				iri.WithTaskPollBackoff(time.Millisecond, 5*time.Millisecond),
			}
		})

		pod := testPod()
		pod.Annotations[annotationIRITransferMode] = "iri"
		pod.Annotations[annotationIRIStageOut] = "true"
		pod.Annotations[annotationIRIOutputDest] = "out.txt"
		if err := prov.CreatePod(context.Background(), pod); err != nil {
			t.Fatalf("CreatePod: %v", err)
		}

		exit0 := 0
		remoteOut := "/pscratch/sd/a/alice/vk-provider-nersc/demo/out.txt"
		srv.mu.Lock()
		srv.remoteFiles[remoteOut] = []byte("once-only")
		srv.jobs["iri-job-1"] = iri.Job{ID: "iri-job-1", Status: &iri.JobStatus{State: iri.JobStateCompleted, ExitCode: &exit0}}
		srv.mu.Unlock()

		var (
			wg        sync.WaitGroup
			statuses  = make([]*corev1.PodStatus, 2)
			statusErr = make([]error, 2)
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			statuses[0], statusErr[0] = prov.GetPodStatus(context.Background(), pod.Namespace, pod.Name)
		}()
		<-enteredDownload
		go func() {
			defer wg.Done()
			statuses[1], statusErr[1] = prov.GetPodStatus(context.Background(), pod.Namespace, pod.Name)
		}()
		// Give goroutine 2 a moment to observe transferStarting while goroutine 1 is blocked in DownloadFile.
		time.Sleep(15 * time.Millisecond)
		close(releaseDownload)
		wg.Wait()

		for i, err := range statusErr {
			if err != nil {
				t.Fatalf("GetPodStatus[%d] error: %v", i, err)
			}
		}
		if statuses[0].Phase != corev1.PodSucceeded || statuses[0].Reason != "StageOutComplete" {
			t.Fatalf("statuses[0] = %s/%s, want Succeeded/StageOutComplete", statuses[0].Phase, statuses[0].Reason)
		}
		if statuses[1].Phase != corev1.PodRunning || statuses[1].Reason != "StageOutStarting" {
			t.Fatalf("statuses[1] = %s/%s, want Running/StageOutStarting", statuses[1].Phase, statuses[1].Reason)
		}

		srv.mu.Lock()
		var downloadOps int
		for _, op := range srv.operations {
			if op == "download:"+remoteOut {
				downloadOps++
			}
		}
		srv.mu.Unlock()
		if downloadOps != 1 {
			t.Fatalf("DownloadFile calls = %d, want strictly 1", downloadOps)
		}
	})

	t.Run("concurrent Globus StartTransfer invoked once", func(t *testing.T) {
		srv := newMockIRIServer()
		bg := &blockingGlobusClient{
			enteredStart: make(chan struct{}),
			releaseStart: make(chan struct{}),
		}
		prov := newTestIRIProvider(t, srv, func(cfg *ProviderConfig) {
			cfg.GlobusClientResolver = staticGlobusClientResolver{client: bg}
		})

		pod := testPod()
		pod.Annotations[annotationGlobusCredentialSecretName] = "globus-creds"
		pod.Annotations[annotationGlobusStagingCollectionID] = testStagingCollectionID
		pod.Annotations[annotationIRIStageOut] = "true"
		pod.Annotations[annotationGlobusOutputDest] = "globus://" + testDestinationCollectionID + "/cfs/out"
		if err := prov.CreatePod(context.Background(), pod); err != nil {
			t.Fatalf("CreatePod: %v", err)
		}

		exit0 := 0
		srv.mu.Lock()
		srv.jobs["iri-job-1"] = iri.Job{ID: "iri-job-1", Status: &iri.JobStatus{State: iri.JobStateCompleted, ExitCode: &exit0}}
		srv.mu.Unlock()

		var (
			wg        sync.WaitGroup
			statuses  = make([]*corev1.PodStatus, 2)
			statusErr = make([]error, 2)
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			statuses[0], statusErr[0] = prov.GetPodStatus(context.Background(), pod.Namespace, pod.Name)
		}()
		<-bg.enteredStart
		go func() {
			defer wg.Done()
			statuses[1], statusErr[1] = prov.GetPodStatus(context.Background(), pod.Namespace, pod.Name)
		}()
		time.Sleep(15 * time.Millisecond)
		close(bg.releaseStart)
		wg.Wait()

		for i, err := range statusErr {
			if err != nil {
				t.Fatalf("GetPodStatus[%d] error: %v", i, err)
			}
		}
		if statuses[0].Phase != corev1.PodSucceeded || statuses[0].Reason != "StageOutComplete" {
			t.Fatalf("statuses[0] = %s/%s, want Succeeded/StageOutComplete", statuses[0].Phase, statuses[0].Reason)
		}
		if statuses[1].Phase != corev1.PodRunning || statuses[1].Reason != "StageOutStarting" {
			t.Fatalf("statuses[1] = %s/%s, want Running/StageOutStarting", statuses[1].Phase, statuses[1].Reason)
		}

		bg.mu.Lock()
		starts := bg.startCount
		bg.mu.Unlock()
		if starts != 1 {
			t.Fatalf("StartTransfer calls = %d, want strictly 1", starts)
		}
	})
}

func TestFollowPodLogsCloseCancelsBackgroundPollingAndInitialTailLines(t *testing.T) {
	t.Run("Close stops IRI follow polling promptly while pending", func(t *testing.T) {
		srv := newMockIRIServer()
		prov := newTestIRIProvider(t, srv)
		prov.SetLogPollInterval(5 * time.Millisecond)

		pod := testPod()
		if err := prov.CreatePod(context.Background(), pod); err != nil {
			t.Fatalf("CreatePod: %v", err)
		}

		firstPoll := make(chan struct{})
		var firstOnce sync.Once
		srv.mu.Lock()
		srv.statusCallback = func(jobID string, call int) (iri.Job, bool) {
			firstOnce.Do(func() { close(firstPoll) })
			return iri.Job{ID: jobID, Status: &iri.JobStatus{State: iri.JobStateQueued}}, true
		}
		srv.mu.Unlock()

		rc, err := prov.GetPodLogs(context.Background(), pod.Namespace, pod.Name, "main", &corev1.PodLogOptions{Follow: true})
		if err != nil {
			t.Fatalf("GetPodLogs: %v", err)
		}
		select {
		case <-firstPoll:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for initial IRI follow poll")
		}

		if err := rc.Close(); err != nil {
			t.Fatalf("rc.Close(): %v", err)
		}
		time.Sleep(20 * time.Millisecond)

		srv.mu.Lock()
		countAfterClose := srv.statusCallCountByID["iri-job-1"]
		srv.mu.Unlock()

		time.Sleep(40 * time.Millisecond)

		srv.mu.Lock()
		countLater := srv.statusCallCountByID["iri-job-1"]
		srv.mu.Unlock()
		if countLater != countAfterClose {
			t.Fatalf("IRI status polls continued after Close(): %d -> %d", countAfterClose, countLater)
		}
	})

	t.Run("Close stops SFAPI follow polling promptly while pending", func(t *testing.T) {
		client := &fakeJobClient{
			submitJobID: "sf-pending-1",
			statusByJob: map[string]string{"sf-pending-1": "pending"},
		}
		prov := newTestProvider(client)
		prov.SetLogPollInterval(5 * time.Millisecond)

		pod := testPod()
		if err := prov.CreatePod(context.Background(), pod); err != nil {
			t.Fatalf("CreatePod: %v", err)
		}

		rc, err := prov.GetPodLogs(context.Background(), pod.Namespace, pod.Name, "main", &corev1.PodLogOptions{Follow: true})
		if err != nil {
			t.Fatalf("GetPodLogs: %v", err)
		}
		time.Sleep(15 * time.Millisecond)
		if err := rc.Close(); err != nil {
			t.Fatalf("rc.Close(): %v", err)
		}
		// Ensure Read unblocks immediately after Close.
		buf := make([]byte, 16)
		if _, err := rc.Read(buf); err == nil {
			t.Fatal("expected error reading from closed follow stream")
		}
	})

	t.Run("IRI follow with TailLines on running job tails initial lines then streams new lines", func(t *testing.T) {
		srv := newMockIRIServer()
		prov := newTestIRIProvider(t, srv)
		prov.SetLogPollInterval(5 * time.Millisecond)

		pod := testPod()
		pod.Name = "tail-follow"
		if err := prov.CreatePod(context.Background(), pod); err != nil {
			t.Fatalf("CreatePod: %v", err)
		}

		logPath := "/pscratch/sd/a/alice/vk-provider-nersc/tail-follow/tail-follow.out"
		exit0 := 0
		srv.mu.Lock()
		srv.remoteFiles[logPath] = []byte("line-1\nline-2\nline-3\nline-4\n")
		srv.statusCallback = func(jobID string, call int) (iri.Job, bool) {
			if call == 1 {
				return iri.Job{ID: jobID, Status: &iri.JobStatus{State: iri.JobStateActive}}, true
			}
			srv.remoteFiles[logPath] = []byte("line-1\nline-2\nline-3\nline-4\nline-5\n")
			return iri.Job{ID: jobID, Status: &iri.JobStatus{State: iri.JobStateCompleted, ExitCode: &exit0}}, true
		}
		srv.mu.Unlock()

		tailLines := int64(2)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		rc, err := prov.GetPodLogs(ctx, pod.Namespace, pod.Name, "main", &corev1.PodLogOptions{
			Follow:    true,
			TailLines: &tailLines,
		})
		if err != nil {
			t.Fatalf("GetPodLogs(Follow=true, TailLines=2): %v", err)
		}
		defer rc.Close()

		got, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		want := "line-3\nline-4\nline-5\n"
		if string(got) != want {
			t.Fatalf("streamed tail+follow logs = %q, want %q", string(got), want)
		}
	})
}
