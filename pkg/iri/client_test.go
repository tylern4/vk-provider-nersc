package iri

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var (
	testComputeResources = []Resource{
		{ID: "comp-jobs-uuid", Name: "jobs", Group: "perlmutter", ResourceType: "urn:doe-iri:resource:compute"},
		{ID: "comp-login-uuid", Name: "login", Group: "perlmutter", ResourceType: "urn:doe-iri:resource:compute"},
	}
	testFilesystemResources = []Resource{
		{ID: "fs-scratch-uuid", Name: "scratch", Group: "perlmutter", ResourceType: "urn:doe-iri:resource:storage"},
		{ID: "fs-cfs-uuid", Name: "cfs", Group: "perlmutter", ResourceType: "urn:doe-iri:resource:storage"},
		{ID: "fs-common-uuid", Name: "common", Group: "perlmutter", ResourceType: "urn:doe-iri:resource:storage"},
		{ID: "fs-homes-uuid", Name: "homes", Group: "perlmutter", ResourceType: "urn:doe-iri:resource:storage"},
		{ID: "fs-dtns-uuid", Name: "dtns", Group: "dtn", ResourceType: "urn:doe-iri:resource:storage"},
	}
)

type handlerRoundTripper struct {
	handler http.Handler
}

func (rt handlerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	clone := req.Clone(req.Context())
	if clone.Body == nil {
		clone.Body = http.NoBody
	}
	rec := httptest.NewRecorder()
	rt.handler.ServeHTTP(rec, clone)
	return rec.Result(), nil
}

func canDialLoopback() bool {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	srv.Start()
	defer srv.Close()
	resp, err := srv.Client().Get(srv.URL)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return true
}

var loopbackAvailable = canDialLoopback()

func newTestService(t *testing.T, handler http.Handler, opts ...ServiceOption) (*Service, *httptest.Server) {
	t.Helper()
	var (
		baseURL    string
		httpClient *http.Client
		srv        *httptest.Server
	)
	if loopbackAvailable {
		srv = httptest.NewServer(handler)
		t.Cleanup(srv.Close)
		baseURL = srv.URL + "/api/v2/"
		httpClient = srv.Client()
	} else {
		baseURL = "http://iri.test/api/v2/"
		httpClient = &http.Client{Transport: handlerRoundTripper{handler: handler}}
	}

	baseOpts := []ServiceOption{
		WithHTTPClient(httpClient),
		WithTaskPollBackoff(1*time.Millisecond, 5*time.Millisecond),
		WithRetryBackoff(1*time.Millisecond, 5*time.Millisecond, 3),
	}
	baseOpts = append(baseOpts, opts...)

	svc, err := NewService(baseURL, baseOpts...)
	if err != nil {
		t.Fatalf("NewService returned unexpected error: %v", err)
	}
	return svc, srv
}

func writeJSON(t *testing.T, w http.ResponseWriter, status int, v any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Errorf("encode response JSON: %v", err)
	}
}

func TestConstantsAndServiceValidation(t *testing.T) {
	if DefaultEndpoint != "https://api.iri.nersc.gov/api/v2" {
		t.Fatalf("DefaultEndpoint = %q, want https://api.iri.nersc.gov/api/v2", DefaultEndpoint)
	}
	if MaxInlineTransferBytes != 5*1024*1024 {
		t.Fatalf("MaxInlineTransferBytes = %d, want 5242880", MaxInlineTransferBytes)
	}

	svc, err := NewService("")
	if err != nil {
		t.Fatalf("NewService(\"\") returned error: %v", err)
	}
	if svc.Endpoint() != DefaultEndpoint {
		t.Fatalf("Endpoint() = %q, want %q", svc.Endpoint(), DefaultEndpoint)
	}

	for _, bad := range []string{"not-a-url", "ftp://api.iri.nersc.gov/api/v2", "https:///api/v2"} {
		if _, err := NewService(bad); err == nil {
			t.Fatalf("NewService(%q) succeeded, want validation error", bad)
		}
	}

	standalone := New("", " my-token ")
	if standalone.Endpoint != DefaultEndpoint || standalone.Token != "my-token" {
		t.Fatalf("New(\"\", \" my-token \") = (%q, %q)", standalone.Endpoint, standalone.Token)
	}
}

func TestPublicEndpointsAllowEmptyTokenAndOmitAuthHeader(t *testing.T) {
	svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "" {
			t.Errorf("unexpected Authorization header on public endpoint %s: %q", r.URL.Path, got)
		}
		if got := r.Header.Get("Accept"); got != "application/json" {
			t.Errorf("Accept header = %q, want application/json", got)
		}
		switch r.URL.Path {
		case "/api/v2/facility":
			writeJSON(t, w, http.StatusOK, Facility{ID: "nersc", ShortName: "NERSC"})
		case "/api/v2/status/resources":
			writeJSON(t, w, http.StatusOK, testComputeResources)
		case "/api/v2/compute/resources":
			writeJSON(t, w, http.StatusOK, testComputeResources)
		case "/api/v2/filesystem/resources":
			if r.Method != http.MethodPost {
				t.Errorf("filesystem/resources method = %s, want POST", r.Method)
			}
			writeJSON(t, w, http.StatusOK, testFilesystemResources)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	anon := svc.Client("")
	ctx := context.Background()

	fac, err := anon.GetFacility(ctx)
	if err != nil || fac.ShortName != "NERSC" {
		t.Fatalf("GetFacility = (%+v, %v)", fac, err)
	}
	statusRes, err := anon.StatusResources(ctx)
	if err != nil || len(statusRes) != 2 {
		t.Fatalf("StatusResources = (%d, %v)", len(statusRes), err)
	}
	compRes, err := anon.ComputeResources(ctx)
	if err != nil || len(compRes) != 2 {
		t.Fatalf("ComputeResources = (%d, %v)", len(compRes), err)
	}
	fsRes, err := anon.FilesystemResources(ctx)
	if err != nil || len(fsRes) != 5 {
		t.Fatalf("FilesystemResources = (%d, %v)", len(fsRes), err)
	}
}

func TestPrivilegedEndpointsFailFastWithoutToken(t *testing.T) {
	var hits atomic.Int32
	svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))

	c := svc.Client("   ")
	ctx := context.Background()

	calls := []struct {
		name string
		fn   func() error
	}{
		{"WhoAmI", func() error { _, err := c.WhoAmI(ctx); return err }},
		{"StorageLocations", func() error { _, err := c.StorageLocations(ctx, "scratch", "scratch"); return err }},
		{"ResolveScratchBase", func() error { _, err := c.ResolveScratchBase(ctx); return err }},
		{"SubmitJob", func() error { _, err := c.SubmitJob(ctx, "jobs", JobSpec{Executable: "/bin/true"}, "k"); return err }},
		{"GetJob", func() error { _, err := c.GetJob(ctx, "jobs", "123", false); return err }},
		{"GetJobStatus", func() error { _, err := c.GetJobStatus(ctx, "jobs", "123"); return err }},
		{"CancelJob", func() error { return c.CancelJob(ctx, "jobs", "123") }},
		{"GetTask", func() error { _, err := c.GetTask(ctx, "t-1"); return err }},
		{"WaitForTask", func() error { _, err := c.WaitForTask(ctx, "t-1"); return err }},
		{"Mkdir", func() error { return c.Mkdir(ctx, "scratch", "/pscratch/a", true) }},
		{"UploadFile", func() error { return c.UploadFile(ctx, "scratch", "/pscratch/a", "a", strings.NewReader("x")) }},
		{"ViewFile", func() error { _, err := c.ViewFile(ctx, "scratch", "/pscratch/a", 0, 10); return err }},
		{"TailFile", func() error { _, err := c.TailFile(ctx, "scratch", "/pscratch/a", nil, nil); return err }},
		{"StatFile", func() error { _, err := c.StatFile(ctx, "scratch", "/pscratch/a"); return err }},
		{"DownloadFile", func() error { _, err := c.DownloadFile(ctx, "scratch", "/pscratch/a"); return err }},
		{"Remove", func() error { return c.Remove(ctx, "scratch", "/pscratch/a") }},
	}

	for _, tc := range calls {
		if err := tc.fn(); err == nil || !strings.Contains(err.Error(), "token is required") {
			t.Fatalf("%s error = %v, want token required error", tc.name, err)
		}
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("HTTP hits = %d, want 0 when token is empty", got)
	}
}

func TestFilesystemResourcesFallsBackFromPost405ToGetAndCachesWithTTL(t *testing.T) {
	var postCount, getCount, computeCount atomic.Int32
	var mu sync.Mutex
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/compute/resources":
			computeCount.Add(1)
			writeJSON(t, w, http.StatusOK, testComputeResources)
		case "/api/v2/filesystem/resources":
			if r.Method == http.MethodPost {
				postCount.Add(1)
				w.Header().Set("Allow", "GET")
				writeJSON(t, w, http.StatusMethodNotAllowed, Problem{
					Status: 405,
					Title:  "Method Not Allowed",
					Detail: "Use GET",
				})
				return
			}
			if r.Method == http.MethodGet {
				getCount.Add(1)
				writeJSON(t, w, http.StatusOK, testFilesystemResources)
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
	}), WithResourceCacheTTL(15*time.Minute), WithClock(func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}))

	c1 := svc.Client("tok-1")
	c2 := svc.Client("tok-2")
	ctx := context.Background()

	res, err := c1.FilesystemResources(ctx)
	if err != nil {
		t.Fatalf("FilesystemResources failed: %v", err)
	}
	if len(res) != len(testFilesystemResources) {
		t.Fatalf("len(res) = %d, want %d", len(res), len(testFilesystemResources))
	}
	if postCount.Load() != 1 || getCount.Load() != 1 {
		t.Fatalf("counts = (post=%d, get=%d), want (1, 1)", postCount.Load(), getCount.Load())
	}

	// Shared cache across clients on the same Service.
	if _, err := c2.FilesystemResources(ctx); err != nil {
		t.Fatalf("second FilesystemResources failed: %v", err)
	}
	if postCount.Load() != 1 || getCount.Load() != 1 {
		t.Fatalf("cached counts = (post=%d, get=%d), want (1, 1)", postCount.Load(), getCount.Load())
	}

	if _, err := c1.ComputeResources(ctx); err != nil {
		t.Fatalf("ComputeResources failed: %v", err)
	}
	if _, err := c2.ComputeResources(ctx); err != nil {
		t.Fatalf("second ComputeResources failed: %v", err)
	}
	if computeCount.Load() != 1 {
		t.Fatalf("computeCount = %d, want 1", computeCount.Load())
	}

	// Advance clock past 15m TTL.
	mu.Lock()
	now = now.Add(16 * time.Minute)
	mu.Unlock()

	if _, err := c1.ComputeResources(ctx); err != nil {
		t.Fatalf("post-TTL ComputeResources failed: %v", err)
	}
	if computeCount.Load() != 2 {
		t.Fatalf("computeCount after TTL = %d, want 2", computeCount.Load())
	}

	// Explicit invalidation.
	c1.InvalidateResources()
	if _, err := c1.ComputeResources(ctx); err != nil {
		t.Fatalf("post-invalidate ComputeResources failed: %v", err)
	}
	if computeCount.Load() != 3 {
		t.Fatalf("computeCount after InvalidateResources = %d, want 3", computeCount.Load())
	}
}

func TestMatchResourceStrictThreePassAndAmbiguityProtection(t *testing.T) {
	resources := []Resource{
		{ID: "uuid-jobs", Name: "jobs", Group: "perlmutter"},
		{ID: "uuid-scratch", Name: "scratch", Group: "perlmutter"},
		{ID: "uuid-dtns", Name: "dtns", Group: "dtn"},
		// Edge case: an ID equal to another resource's Name to prove Pass 1 precedes Pass 2.
		{ID: "shadow", Name: "other", Group: "special"},
		{ID: "uuid-shadow-name", Name: "shadow", Group: "special"},
	}

	// Pass 1: exact ID beats Pass 2 Name.
	got, err := MatchResource(resources, "shadow")
	if err != nil || got.ID != "shadow" {
		t.Fatalf("Pass 1 MatchResource(\"shadow\") = (%+v, %v), want ID=shadow", got, err)
	}

	// Pass 2: exact Name beats Pass 3 ambiguous Group.
	got, err = MatchResource(resources, "jobs")
	if err != nil || got.ID != "uuid-jobs" {
		t.Fatalf("Pass 2 MatchResource(\"jobs\") = (%+v, %v), want uuid-jobs", got, err)
	}

	// Pass 3: unique Group succeeds when Passes 1 & 2 find 0 matches.
	got, err = MatchResource(resources, "dtn")
	if err != nil || got.ID != "uuid-dtns" {
		t.Fatalf("Pass 3 MatchResource(\"dtn\") = (%+v, %v), want uuid-dtns", got, err)
	}

	// Pass 3: multi-match on group="perlmutter" MUST fail with descriptive ambiguity error!
	_, err = MatchResource(resources, "perlmutter")
	if err == nil || !strings.Contains(err.Error(), "ambiguous") || !strings.Contains(err.Error(), "uuid-jobs") || !strings.Contains(err.Error(), "uuid-scratch") {
		t.Fatalf("MatchResource(\"perlmutter\") error = %v, want descriptive ambiguity error listing resources", err)
	}

	// Duplicate Name in Pass 2 must also fail unambiguously.
	dupNames := []Resource{
		{ID: "1", Name: "dup", Group: "g1"},
		{ID: "2", Name: "dup", Group: "g2"},
	}
	if _, err := MatchResource(dupNames, "dup"); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("duplicate name error = %v, want ambiguity error", err)
	}

	// Not found lists available resources.
	if _, err := MatchResource(resources, "nonexistent"); err == nil || !strings.Contains(err.Error(), "not found") || !strings.Contains(err.Error(), "uuid-jobs") {
		t.Fatalf("not found error = %v, want descriptive available list", err)
	}
}

func TestResolveComputeAndFilesystemSelectorsAndStale404Refresh(t *testing.T) {
	var currentJobsID atomic.Value
	currentJobsID.Store("stale-jobs-uuid")
	var discoveryCalls atomic.Int32

	svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/compute/resources":
			discoveryCalls.Add(1)
			writeJSON(t, w, http.StatusOK, []Resource{
				{ID: currentJobsID.Load().(string), Name: "jobs", Group: "perlmutter"},
			})
		case "/api/v2/filesystem/resources":
			writeJSON(t, w, http.StatusOK, testFilesystemResources)
		case "/api/v2/compute/status/stale-jobs-uuid/job-1":
			// Simulate rotated resource UUID on server: update discovery & return 404.
			currentJobsID.Store("fresh-jobs-uuid")
			writeJSON(t, w, http.StatusNotFound, Problem{Status: 404, Title: "Not Found", Detail: "Resource stale-jobs-uuid not found"})
		case "/api/v2/compute/status/fresh-jobs-uuid/job-1":
			writeJSON(t, w, http.StatusOK, Job{ID: "job-1", Status: &JobStatus{State: JobStateActive}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	client := svc.Client("tok")
	ctx := context.Background()

	// Canonical compute normalization: "" and "perlmutter" -> "jobs".
	for _, sel := range []string{"", "perlmutter", "jobs"} {
		res, err := client.ResolveComputeResource(ctx, sel)
		if err != nil || res.Name != "jobs" {
			t.Fatalf("ResolveComputeResource(%q) = (%+v, %v)", sel, res, err)
		}
	}

	// Canonical filesystem path-prefix inference.
	fsCases := []struct {
		selector string
		path     string
		wantID   string
	}{
		{"", "/pscratch/sd/a/alice/job", "fs-scratch-uuid"},
		{"perlmutter", "/pscratch", "fs-scratch-uuid"},
		{"", "/global/cfs/cdirs/m1234/input", "fs-cfs-uuid"},
		{"perlmutter", "/global/common/software/m1234", "fs-common-uuid"},
		{"", "/global/homes/a/alice/file", "fs-homes-uuid"},
		{"", "/global/u1/a/alice/file", "fs-homes-uuid"},
		{"", "/global/u2/a/alice/file", "fs-homes-uuid"},
		{"", "/var/tmp/something", "fs-scratch-uuid"},
		{"dtns", "/pscratch/sd/a/alice/job", "fs-dtns-uuid"},
		{"fs-cfs-uuid", "/pscratch/sd/a/alice/job", "fs-cfs-uuid"},
	}
	for _, tc := range fsCases {
		res, err := client.ResolveFilesystemResource(ctx, tc.selector, tc.path)
		if err != nil || res.ID != tc.wantID {
			t.Fatalf("ResolveFilesystemResource(%q, %q) = (%+v, %v), want ID=%s", tc.selector, tc.path, res, err, tc.wantID)
		}
	}

	// Stale cached resource UUID 404 triggers automatic cache invalidation + 1x re-discovery.
	job, err := client.GetJob(ctx, "perlmutter", "job-1", false)
	if err != nil {
		t.Fatalf("GetJob after resource UUID rotation failed: %v", err)
	}
	if job.ID != "job-1" || discoveryCalls.Load() != 2 {
		t.Fatalf("job = %+v, discoveryCalls = %d, want 2", job, discoveryCalls.Load())
	}
}

func TestResolveScratchBaseViaStorageLocationsAndWhoAmIFallback(t *testing.T) {
	var storageHits, whoamiHits atomic.Int32
	svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		switch r.URL.Path {
		case "/api/v2/filesystem/resources":
			writeJSON(t, w, http.StatusOK, testFilesystemResources)
		case "/api/v2/storage/locations/fs-scratch-uuid":
			storageHits.Add(1)
			if got := r.URL.Query().Get("logicalpath"); got != "scratch" {
				t.Errorf("logicalpath = %q, want scratch", got)
			}
			switch token {
			case "tok-storage":
				writeJSON(t, w, http.StatusOK, []StorageInstance{
					{
						LogicalName: "scratch",
						Path:        "/pscratch/sd/a/alice",
						Access:      AccessPermissions{Read: true, Write: true, Execute: true},
					},
				})
			case "tok-501":
				writeJSON(t, w, http.StatusNotImplemented, Problem{Status: 501, Title: "Not Implemented"})
			case "tok-readonly":
				writeJSON(t, w, http.StatusOK, []StorageInstance{
					{
						LogicalName: "scratch",
						Path:        "/pscratch/sd/b/bob",
						Access:      AccessPermissions{Read: true, Write: false, Execute: true},
					},
				})
			default:
				writeJSON(t, w, http.StatusNotFound, Problem{Status: 404, Title: "Not Found"})
			}
		case "/api/v2/account/whoami":
			whoamiHits.Add(1)
			switch token {
			case "tok-501":
				writeJSON(t, w, http.StatusOK, WhoAmI{Username: "bob_user-1"})
			case "tok-readonly":
				writeJSON(t, w, http.StatusOK, WhoAmI{Username: "carol.scientist"})
			case "tok-baduser":
				writeJSON(t, w, http.StatusOK, WhoAmI{Username: "../evil"})
			default:
				w.WriteHeader(http.StatusUnauthorized)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	ctx := context.Background()

	// 1. StorageLocations primary path + per-token-SHA256 cache across Client instances.
	got1, err := svc.Client("tok-storage").ResolveScratchBase(ctx)
	if err != nil || got1 != "/pscratch/sd/a/alice/vk-provider-nersc" {
		t.Fatalf("ResolveScratchBase(tok-storage) = (%q, %v)", got1, err)
	}
	got1Cached, err := svc.Client("tok-storage").ResolveScratchBase(ctx)
	if err != nil || got1Cached != got1 || storageHits.Load() != 1 {
		t.Fatalf("cached ResolveScratchBase = (%q, %v), storageHits=%d, want 1", got1Cached, err, storageHits.Load())
	}

	// 2. Fallback on 501 Not Implemented -> WhoAmI.
	got2, err := svc.Client("tok-501").ResolveScratchBase(ctx)
	if err != nil || got2 != "/pscratch/sd/b/bob_user-1/vk-provider-nersc" {
		t.Fatalf("ResolveScratchBase(tok-501) = (%q, %v)", got2, err)
	}
	if whoamiHits.Load() != 1 {
		t.Fatalf("whoamiHits = %d, want 1", whoamiHits.Load())
	}

	// 3. Fallback when StorageLocations returns only read-only instances.
	got3, err := svc.Client("tok-readonly").ResolveScratchBase(ctx)
	if err != nil || got3 != "/pscratch/sd/c/carol.scientist/vk-provider-nersc" {
		t.Fatalf("ResolveScratchBase(tok-readonly) = (%q, %v)", got3, err)
	}

	// 4. Reject unsafe username from WhoAmI.
	if _, err := svc.Client("tok-baduser").ResolveScratchBase(ctx); err == nil || !strings.Contains(err.Error(), "invalid username") {
		t.Fatalf("unsafe username error = %v, want invalid username error", err)
	}
}

func TestSubmitJobStrictJSONAndIdempotency501FallbackAndNoUnsafeRetry(t *testing.T) {
	var submitAttempts atomic.Int32
	var receivedBodies []map[string]any
	var receivedIdempKeys []string
	var mu sync.Mutex

	svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/compute/resources":
			writeJSON(t, w, http.StatusOK, testComputeResources)
		case "/api/v2/compute/job/comp-jobs-uuid":
			attempt := submitAttempts.Add(1)
			raw, _ := io.ReadAll(r.Body)
			var decoded map[string]any
			if err := json.Unmarshal(raw, &decoded); err != nil {
				t.Errorf("unmarshal JobSpec: %v", err)
			}
			idemp := r.Header.Get("Idempotency-Key")
			mu.Lock()
			receivedBodies = append(receivedBodies, decoded)
			receivedIdempKeys = append(receivedIdempKeys, idemp)
			mu.Unlock()

			if idemp == "key-501" {
				writeJSON(t, w, http.StatusNotImplemented, Problem{
					Status: 501,
					Title:  "Not Implemented",
					Detail: "Idempotency-Key header is not supported",
				})
				return
			}
			if idemp == "key-transient" && attempt == 3 {
				writeJSON(t, w, http.StatusServiceUnavailable, Problem{Status: 503, Title: "Service Unavailable"})
				return
			}
			if idemp == "" && decoded["name"] == "no-idemp-503" {
				writeJSON(t, w, http.StatusServiceUnavailable, Problem{Status: 503, Title: "Service Unavailable"})
				return
			}
			writeJSON(t, w, http.StatusOK, Job{ID: "slurm-999"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	client := svc.Client("secret-token")
	ctx := context.Background()

	spec := JobSpec{
		Name:       "strict-job",
		Executable: "/bin/sh",
		Arguments:  []string{"-c", "echo hi"},
		Container: &ContainerSpec{
			Image: "ubuntu:24.04",
			VolumeMounts: []VolumeMount{
				{Source: "/pscratch/sd/a/alice/in", Target: "/in", ReadOnly: true},
				{Source: "/pscratch/sd/a/alice/out", Target: "/out", ReadOnly: false},
			},
		},
		Resources: &ResourceSpec{
			NodeCount:          1,
			ProcessesPerNode:   1,
			CPUCoresPerProcess: 4,
			ExclusiveNodeUse:   BoolPtr(false),
			Memory:             4294967296,
		},
		Attributes: &JobAttributes{
			Duration:  1800,
			QueueName: "regular",
		},
	}

	// 1. Submit with Idempotency-Key encountering 501 -> retries once without header.
	job, err := client.SubmitJob(ctx, "perlmutter", spec, "key-501")
	if err != nil || job.ID != "slurm-999" {
		t.Fatalf("SubmitJob(key-501) = (%+v, %v)", job, err)
	}
	if len(receivedIdempKeys) != 2 || receivedIdempKeys[0] != "key-501" || receivedIdempKeys[1] != "" {
		t.Fatalf("receivedIdempKeys = %v, want [\"key-501\", \"\"]", receivedIdempKeys)
	}

	// Verify strict OpenAPI v2 JSON: empty optional strings omitted, read_only=false and exclusive_node_use=false present!
	body := receivedBodies[0]
	for _, forbiddenEmptyKey := range []string{"directory", "stdin_path", "stdout_path", "stderr_path", "pre_launch", "post_launch", "launcher"} {
		if _, exists := body[forbiddenEmptyKey]; exists {
			t.Fatalf("empty optional field %q must be omitted from JobSpec JSON: %v", forbiddenEmptyKey, body)
		}
	}
	resourcesMap := body["resources"].(map[string]any)
	if excl, ok := resourcesMap["exclusive_node_use"].(bool); !ok || excl != false {
		t.Fatalf("exclusive_node_use = %v, want explicit false", resourcesMap["exclusive_node_use"])
	}
	containerMap := body["container"].(map[string]any)
	mounts := containerMap["volume_mounts"].([]any)
	outMount := mounts[1].(map[string]any)
	if ro, ok := outMount["read_only"].(bool); !ok || ro != false {
		t.Fatalf("VolumeMount read_only = %v, want explicit false (OpenAPI defaults to true!)", outMount["read_only"])
	}

	// 2. Submit WITH Idempotency-Key retries transient 503 and succeeds.
	job, err = client.SubmitJob(ctx, "jobs", spec, "key-transient")
	if err != nil || job.ID != "slurm-999" {
		t.Fatalf("SubmitJob(key-transient) = (%+v, %v)", job, err)
	}

	// 3. Submit WITHOUT Idempotency-Key MUST NOT retry transient 503!
	before := submitAttempts.Load()
	noIdempSpec := spec
	noIdempSpec.Name = "no-idemp-503"
	_, err = client.SubmitJob(ctx, "jobs", noIdempSpec, "")
	if err == nil || !IsStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("SubmitJob without Idempotency-Key error = %v, want 503", err)
	}
	if delta := submitAttempts.Load() - before; delta != 1 {
		t.Fatalf("non-idempotent SubmitJob attempts = %d, want exactly 1", delta)
	}
}

func TestGetJobStatusNormalizationAndCancelJobIdempotency(t *testing.T) {
	exitZero := 0
	exitNonZero := 137

	jobsByID := map[string]Job{
		"j-new":       {ID: "j-new", Status: &JobStatus{State: JobStateNew}},
		"j-queued":    {ID: "j-queued", Status: &JobStatus{State: JobStateQueued}},
		"j-held":      {ID: "j-held", Status: &JobStatus{State: JobStateHeld}},
		"j-active":    {ID: "j-active", Status: &JobStatus{State: JobStateActive}, JobSpec: &JobSpec{StdoutPath: "/pscratch/sd/a/alice/active.out"}},
		"j-ok-nil":    {ID: "j-ok-nil", Status: &JobStatus{State: JobStateCompleted, MetaData: map[string]any{"StdOut": "/pscratch/sd/a/alice/meta.out"}}},
		"j-ok-zero":   {ID: "j-ok-zero", Status: &JobStatus{State: JobStateCompleted, ExitCode: &exitZero}},
		"j-exit-137":  {ID: "j-exit-137", Status: &JobStatus{State: JobStateCompleted, ExitCode: &exitNonZero, Message: "OOMKilled"}},
		"j-failed":    {ID: "j-failed", Status: &JobStatus{State: JobStateFailed}},
		"j-canceled":  {ID: "j-canceled", Status: &JobStatus{State: JobStateCanceled}},
		"j-cancelled": {ID: "j-cancelled", Status: &JobStatus{State: JobState("cancelled")}},
	}

	svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v2/compute/resources":
			writeJSON(t, w, http.StatusOK, testComputeResources)
		case strings.HasPrefix(r.URL.Path, "/api/v2/compute/status/comp-jobs-uuid/"):
			if r.URL.Query().Get("historical") != "true" {
				t.Errorf("historical query = %q, want true", r.URL.Query().Get("historical"))
			}
			id := strings.TrimPrefix(r.URL.Path, "/api/v2/compute/status/comp-jobs-uuid/")
			if job, ok := jobsByID[id]; ok {
				writeJSON(t, w, http.StatusOK, job)
				return
			}
			writeJSON(t, w, http.StatusNotFound, Problem{Status: 404, Title: "Not Found", Detail: "No such job"})
		case strings.HasPrefix(r.URL.Path, "/api/v2/compute/cancel/comp-jobs-uuid/"):
			id := strings.TrimPrefix(r.URL.Path, "/api/v2/compute/cancel/comp-jobs-uuid/")
			switch id {
			case "j-active":
				w.WriteHeader(http.StatusNoContent)
			case "j-ok-zero":
				// Already completed job returns 404 on cancel.
				writeJSON(t, w, http.StatusNotFound, Problem{Status: 404, Title: "Not Found", Detail: "Job already finished"})
			case "j-canceled":
				// Already canceled job returns 409 Conflict on cancel.
				writeJSON(t, w, http.StatusConflict, Problem{Status: 409, Title: "Conflict", Detail: "Job already canceled"})
			default:
				writeJSON(t, w, http.StatusNotFound, Problem{Status: 404, Title: "Not Found", Detail: "Unknown job"})
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	c := svc.Client("tok")
	ctx := context.Background()

	cases := []struct {
		jobID      string
		wantState  string
		wantStdout string
		terminal   bool
	}{
		{"j-new", "pending", "", false},
		{"j-queued", "pending", "", false},
		{"j-held", "pending", "", false},
		{"j-active", "running", "/pscratch/sd/a/alice/active.out", false},
		{"j-ok-nil", "completed", "/pscratch/sd/a/alice/meta.out", true},
		{"j-ok-zero", "completed", "", true},
		{"j-exit-137", "failed", "", true},
		{"j-failed", "failed", "", true},
		{"j-canceled", "failed", "", true},
		{"j-cancelled", "failed", "", true},
	}

	for _, tc := range cases {
		info, err := c.GetJobStatus(ctx, "perlmutter", tc.jobID)
		if err != nil {
			t.Fatalf("GetJobStatus(%s) error: %v", tc.jobID, err)
		}
		if info.State != tc.wantState {
			t.Fatalf("GetJobStatus(%s).State = %q, want %q", tc.jobID, info.State, tc.wantState)
		}
		if info.StdoutPath != tc.wantStdout {
			t.Fatalf("GetJobStatus(%s).StdoutPath = %q, want %q", tc.jobID, info.StdoutPath, tc.wantStdout)
		}
		if info.IsTerminal() != tc.terminal {
			t.Fatalf("GetJobStatus(%s).IsTerminal() = %v, want %v", tc.jobID, info.IsTerminal(), tc.terminal)
		}
	}

	// Cancel 204 No Content.
	if err := c.CancelJob(ctx, "perlmutter", "j-active"); err != nil {
		t.Fatalf("CancelJob(j-active) error: %v", err)
	}
	// Cancel 404 on completed job -> idempotent nil.
	if err := c.CancelJob(ctx, "perlmutter", "j-ok-zero"); err != nil {
		t.Fatalf("CancelJob(j-ok-zero) error: %v, want nil", err)
	}
	// Cancel 409 on already-canceled job -> idempotent nil.
	if err := c.CancelJob(ctx, "perlmutter", "j-canceled"); err != nil {
		t.Fatalf("CancelJob(j-canceled) error: %v, want nil", err)
	}
	// Cancel 404 on genuinely missing job -> error with Problem details.
	err := c.CancelJob(ctx, "perlmutter", "j-missing")
	if err == nil || !strings.Contains(err.Error(), "Unknown job") {
		t.Fatalf("CancelJob(j-missing) error = %v, want Problem detail", err)
	}
}

func TestFilesystemAsyncTasksAndLimitsAndDownloadFormats(t *testing.T) {
	var taskPolls sync.Map
	binaryPayload := []byte{0x00, 0x01, 0xfe, 0xff, 'i', 'r', 'i'}

	svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v2/filesystem/resources":
			writeJSON(t, w, http.StatusOK, testFilesystemResources)

		case r.URL.Path == "/api/v2/filesystem/mkdir/fs-scratch-uuid":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["path"] != "/pscratch/sd/a/alice/job1" || body["parent"] != true {
				t.Errorf("mkdir body = %v", body)
			}
			writeJSON(t, w, http.StatusCreated, TaskSubmitResponse{TaskID: "task-mkdir", TaskURI: "/api/v2/task/task-mkdir"})

		case r.URL.Path == "/api/v2/filesystem/upload/fs-scratch-uuid":
			if gotPath := r.URL.Query().Get("path"); gotPath != "/pscratch/sd/a/alice/job1/input.bin" {
				t.Errorf("upload query path = %q", gotPath)
			}
			if err := r.ParseMultipartForm(6 * 1024 * 1024); err != nil {
				t.Errorf("ParseMultipartForm: %v", err)
			}
			f, hdr, err := r.FormFile("file")
			if err != nil {
				t.Errorf("FormFile: %v", err)
			} else {
				data, _ := io.ReadAll(f)
				_ = f.Close()
				if hdr.Filename != "input.bin" || int64(len(data)) != MaxInlineTransferBytes {
					t.Errorf("uploaded (%s, %d bytes), want (input.bin, %d)", hdr.Filename, len(data), MaxInlineTransferBytes)
				}
			}
			writeJSON(t, w, http.StatusOK, TaskSubmitResponse{TaskID: "task-upload", TaskURI: "/api/v2/task/task-upload"})

		case r.URL.Path == "/api/v2/filesystem/view/fs-scratch-uuid":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			sizeVal, _ := body["size"].(float64)
			if int64(sizeVal) != MaxInlineTransferBytes {
				t.Errorf("view size = %v, want clamped %d (never 0!)", body["size"], MaxInlineTransferBytes)
			}
			if body["path"] == "/pscratch/sd/a/alice/empty.out" {
				writeJSON(t, w, http.StatusOK, TaskSubmitResponse{TaskID: "task-view-nil", TaskURI: "/api/v2/task/task-view-nil"})
				return
			}
			writeJSON(t, w, http.StatusOK, TaskSubmitResponse{TaskID: "task-view", TaskURI: "/api/v2/task/task-view"})

		case r.URL.Path == "/api/v2/filesystem/tail/fs-scratch-uuid":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			_, hasLines := body["lines"]
			_, hasBytes := body["bytes"]
			if hasLines == hasBytes {
				t.Errorf("tail body violated oneOf (hasLines=%v, hasBytes=%v): %v", hasLines, hasBytes, body)
			}
			if body["path"] == "/pscratch/sd/a/alice/default-tail.out" && body["lines"] != float64(1000) {
				t.Errorf("default tail lines = %v, want 1000", body["lines"])
			}
			writeJSON(t, w, http.StatusOK, TaskSubmitResponse{TaskID: "task-tail", TaskURI: "/api/v2/task/task-tail"})

		case r.URL.Path == "/api/v2/filesystem/stat/fs-cfs-uuid":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			deref, ok := body["dereference"].(bool)
			if !ok || deref != false {
				t.Errorf("stat dereference = %v, want explicit false", body["dereference"])
			}
			writeJSON(t, w, http.StatusOK, TaskSubmitResponse{TaskID: "task-stat", TaskURI: "/api/v2/task/task-stat"})

		case r.URL.Path == "/api/v2/filesystem/download/fs-scratch-uuid":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			switch body["path"] {
			case "/pscratch/sd/a/alice/plain4.txt":
				writeJSON(t, w, http.StatusOK, TaskSubmitResponse{TaskID: "task-dl-plain", TaskURI: "/api/v2/task/task-dl-plain"})
			case "/pscratch/sd/a/alice/bin-obj.dat":
				writeJSON(t, w, http.StatusOK, TaskSubmitResponse{TaskID: "task-dl-b64obj", TaskURI: "/api/v2/task/task-dl-b64obj"})
			case "/pscratch/sd/a/alice/bin-flag.dat":
				writeJSON(t, w, http.StatusOK, TaskSubmitResponse{TaskID: "task-dl-b64flag", TaskURI: "/api/v2/task/task-dl-b64flag"})
			case "/pscratch/sd/a/alice/hidden-err.txt":
				writeJSON(t, w, http.StatusOK, TaskSubmitResponse{TaskID: "task-hidden-err", TaskURI: "/api/v2/task/task-hidden-err"})
			}

		case r.URL.Path == "/api/v2/filesystem/rm/fs-scratch-uuid":
			writeJSON(t, w, http.StatusOK, TaskSubmitResponse{TaskID: "task-rm", TaskURI: "/api/v2/task/task-rm"})

		case strings.HasPrefix(r.URL.Path, "/api/v2/task/"):
			taskID := strings.TrimPrefix(r.URL.Path, "/api/v2/task/")
			cntAny, _ := taskPolls.LoadOrStore(taskID, new(atomic.Int32))
			pollNum := cntAny.(*atomic.Int32).Add(1)

			if taskID == "task-mkdir" && pollNum == 1 {
				writeJSON(t, w, http.StatusOK, Task{ID: taskID, Status: TaskStatusPending})
				return
			}
			if taskID == "task-mkdir" && pollNum == 2 {
				writeJSON(t, w, http.StatusOK, Task{ID: taskID, Status: TaskStatusActive})
				return
			}

			switch taskID {
			case "task-mkdir", "task-upload", "task-rm":
				writeJSON(t, w, http.StatusOK, Task{ID: taskID, Status: TaskStatusCompleted, Result: map[string]any{"error": ""}})
			case "task-view":
				writeJSON(t, w, http.StatusOK, Task{ID: taskID, Status: TaskStatusCompleted, Result: map[string]any{
					"output": map[string]any{"content": "chunk-hello\n"},
				}})
			case "task-view-nil":
				writeJSON(t, w, http.StatusOK, Task{ID: taskID, Status: TaskStatusCompleted, Result: map[string]any{
					"output": nil,
				}})
			case "task-tail":
				writeJSON(t, w, http.StatusOK, Task{ID: taskID, Status: TaskStatusCompleted, Result: map[string]any{
					"output": "last-lines\n",
				}})
			case "task-stat":
				writeJSON(t, w, http.StatusOK, Task{ID: taskID, Status: TaskStatusCompleted, Result: map[string]any{
					"output": map[string]any{"size": 8192, "mode": 33188, "uid": 1001, "gid": 1002},
				}})
			case "task-dl-plain":
				// 4-character ASCII word "data" would decode to 3 garbage bytes if mistakenly treated as base64!
				writeJSON(t, w, http.StatusOK, Task{ID: taskID, Status: TaskStatusCompleted, Result: map[string]any{
					"output": "data",
				}})
			case "task-dl-b64obj":
				writeJSON(t, w, http.StatusOK, Task{ID: taskID, Status: TaskStatusCompleted, Result: map[string]any{
					"output": map[string]any{
						"content_base64": base64.StdEncoding.EncodeToString(binaryPayload),
					},
				}})
			case "task-dl-b64flag":
				writeJSON(t, w, http.StatusOK, Task{ID: taskID, Status: TaskStatusCompleted, Result: map[string]any{
					"is_binary": true,
					"output":    base64.StdEncoding.EncodeToString(binaryPayload),
				}})
			case "task-hidden-err":
				writeJSON(t, w, http.StatusOK, Task{ID: taskID, Status: TaskStatusCompleted, Result: map[string]any{
					"error": "Permission denied: /pscratch/sd/a/alice/hidden-err.txt",
				}})
			case "task-canceled":
				writeJSON(t, w, http.StatusOK, Task{ID: taskID, Status: TaskStatusCanceled, Result: map[string]any{
					"message": "task canceled by user",
				}})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	c := svc.Client("tok")
	ctx := context.Background()

	// 1. Mkdir (201 Created + pending -> active -> completed polling).
	if err := c.Mkdir(ctx, "", "/pscratch/sd/a/alice/job1", true); err != nil {
		t.Fatalf("Mkdir failed: %v", err)
	}

	// 2. UploadFile: exact 5 MiB succeeds; 5 MiB + 1 byte fails fast!
	fiveMiB := bytes.Repeat([]byte{'A'}, int(MaxInlineTransferBytes))
	if err := c.UploadFile(ctx, "scratch", "/pscratch/sd/a/alice/job1/input.bin", "input.bin", bytes.NewReader(fiveMiB)); err != nil {
		t.Fatalf("UploadFile(5 MiB) failed: %v", err)
	}
	tooLarge := bytes.Repeat([]byte{'B'}, int(MaxInlineTransferBytes)+1)
	if err := c.UploadFile(ctx, "scratch", "/pscratch/sd/a/alice/job1/huge.bin", "huge.bin", bytes.NewReader(tooLarge)); err == nil || !strings.Contains(err.Error(), "5 MiB") {
		t.Fatalf("UploadFile(>5 MiB) error = %v, want 5 MiB limit error", err)
	}

	// 3. ViewFile clamps size=0 and size > 5 MiB to 5242880, and handles nil output -> "".
	viewed, err := c.ViewFile(ctx, "", "/pscratch/sd/a/alice/job1.out", 0, 0)
	if err != nil || viewed != "chunk-hello\n" {
		t.Fatalf("ViewFile(size=0) = (%q, %v)", viewed, err)
	}
	emptyView, err := c.ViewFile(ctx, "", "/pscratch/sd/a/alice/empty.out", 0, 99999999)
	if err != nil || emptyView != "" {
		t.Fatalf("ViewFile(nil output) = (%q, %v)", emptyView, err)
	}

	// 4. TailFile: default lines=1000, explicit bytes, and mutual exclusion check.
	tailed, err := c.TailFile(ctx, "", "/pscratch/sd/a/alice/default-tail.out", nil, nil)
	if err != nil || tailed != "last-lines\n" {
		t.Fatalf("TailFile(default) = (%q, %v)", tailed, err)
	}
	byteCount := int64(256)
	tailedBytes, err := c.TailFile(ctx, "", "/pscratch/sd/a/alice/bytes-tail.out", nil, &byteCount)
	if err != nil || tailedBytes != "last-lines\n" {
		t.Fatalf("TailFile(bytes) = (%q, %v)", tailedBytes, err)
	}
	lineCount := int64(50)
	if _, err := c.TailFile(ctx, "", "/pscratch/sd/a/alice/both.out", &lineCount, &byteCount); err == nil {
		t.Fatal("TailFile with both lines and bytes succeeded, want oneOf validation error")
	}

	// 5. StatFile routes /global/cfs/... to "cfs" and decodes size & octal mode.
	st, err := c.StatFile(ctx, "", "/global/cfs/cdirs/m1234/file.dat")
	if err != nil || st.Size != 8192 || st.Mode != "0100644" || st.IsDir {
		t.Fatalf("StatFile = (%+v, %v)", st, err)
	}

	// 6. DownloadFile: plain 4-char ASCII string ("data") vs base64 object vs is_binary flag.
	plainBytes, err := c.DownloadFile(ctx, "", "/pscratch/sd/a/alice/plain4.txt")
	if err != nil || string(plainBytes) != "data" {
		t.Fatalf("DownloadFile(plain4) = (%q, %v), want exact \"data\"", plainBytes, err)
	}
	objBytes, err := c.DownloadFile(ctx, "", "/pscratch/sd/a/alice/bin-obj.dat")
	if err != nil || !bytes.Equal(objBytes, binaryPayload) {
		t.Fatalf("DownloadFile(b64obj) = (%x, %v), want %x", objBytes, err, binaryPayload)
	}
	flagBytes, err := c.DownloadFile(ctx, "", "/pscratch/sd/a/alice/bin-flag.dat")
	if err != nil || !bytes.Equal(flagBytes, binaryPayload) {
		t.Fatalf("DownloadFile(b64flag) = (%x, %v), want %x", flagBytes, err, binaryPayload)
	}

	// 7. Hidden result.error on status=="completed" MUST return an error!
	if _, err := c.DownloadFile(ctx, "", "/pscratch/sd/a/alice/hidden-err.txt"); err == nil || !strings.Contains(err.Error(), "Permission denied") {
		t.Fatalf("hidden result.error returned %v, want Permission denied error", err)
	}

	// 8. Single-L "canceled" task status returns descriptive error.
	if _, err := c.WaitForTask(ctx, "task-canceled"); err == nil || !strings.Contains(err.Error(), "canceled") {
		t.Fatalf("WaitForTask(task-canceled) = %v, want canceled error", err)
	}

	// 9. Remove succeeds.
	if err := c.Remove(ctx, "", "/pscratch/sd/a/alice/job1"); err != nil {
		t.Fatalf("Remove failed: %v", err)
	}
}

func TestProblemRFC9457ErrorFormatting(t *testing.T) {
	svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusUnprocessableEntity, Problem{
			Type:     "https://iri.science/problems/validation-error",
			Status:   422,
			Title:    "Validation Error",
			Detail:   "Field 'size' must be >= 1",
			Instance: "/api/v2/filesystem/view/123",
		})
	}))

	_, err := svc.Client("tok").GetFacility(context.Background())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Problem == nil {
		t.Fatalf("expected *APIError with Problem, got %T: %v", err, err)
	}
	if !strings.Contains(err.Error(), "422") || !strings.Contains(err.Error(), "Validation Error") || !strings.Contains(err.Error(), "Field 'size' must be >= 1") {
		t.Fatalf("APIError.Error() = %q, want status, title, and detail", err.Error())
	}
}

func TestConcurrentServiceCacheAndClientOperations(t *testing.T) {
	svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/compute/resources":
			writeJSON(t, w, http.StatusOK, testComputeResources)
		case "/api/v2/filesystem/resources":
			writeJSON(t, w, http.StatusOK, testFilesystemResources)
		case "/api/v2/storage/locations/fs-scratch-uuid":
			writeJSON(t, w, http.StatusOK, []StorageInstance{
				{
					LogicalName: "scratch",
					Path:        "/pscratch/sd/a/alice",
					Access:      AccessPermissions{Read: true, Write: true, Execute: true},
				},
			})
		case "/api/v2/task/t-ok":
			writeJSON(t, w, http.StatusOK, Task{ID: "t-ok", Status: TaskStatusCompleted, Result: map[string]any{"output": "ok"}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			tok := "tok-a"
			if i%2 == 1 {
				tok = "tok-b"
			}
			c := svc.Client(tok)
			if _, err := c.ResolveComputeResource(ctx, "perlmutter"); err != nil {
				t.Errorf("ResolveComputeResource: %v", err)
			}
			if _, err := c.ResolveFilesystemResource(ctx, "", "/pscratch/sd/a/alice/x"); err != nil {
				t.Errorf("ResolveFilesystemResource: %v", err)
			}
			if _, err := c.ResolveScratchBase(ctx); err != nil {
				t.Errorf("ResolveScratchBase: %v", err)
			}
			if i%4 == 0 {
				c.InvalidateResources()
			}
			if _, err := c.WaitForTask(ctx, "t-ok"); err != nil {
				t.Errorf("WaitForTask: %v", err)
			}
		}()
	}
	wg.Wait()
}

func TestWaitForTaskDefaultTimeoutBoundsStuckPendingTask(t *testing.T) {
	if DefaultTaskWaitTimeout != 5*time.Minute {
		t.Fatalf("DefaultTaskWaitTimeout = %v, want 5m", DefaultTaskWaitTimeout)
	}

	var polls atomic.Int32
	svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/task/stuck-task" {
			polls.Add(1)
			writeJSON(t, w, http.StatusOK, Task{ID: "stuck-task", Status: TaskStatusPending})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}), WithTaskWaitTimeout(10*time.Second))

	c := svc.Client("tok")
	c.SetTaskWaitTimeout(30 * time.Millisecond)

	start := time.Now()
	_, err := c.WaitForTask(context.Background(), "stuck-task")
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitForTask(stuck-task) error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("WaitForTask took %v, expected bounded timeout near 30ms", elapsed)
	}
	if polls.Load() == 0 {
		t.Fatal("expected at least one GET /task/stuck-task poll before timeout")
	}

	// Verify WithTaskWaitTimeout ServiceOption also bounds WaitForTask directly.
	svc2, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, Task{ID: "stuck-2", Status: TaskStatusPending})
	}), WithTaskWaitTimeout(25*time.Millisecond))
	if _, err := svc2.Client("tok").WaitForTask(context.Background(), "stuck-2"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WithTaskWaitTimeout error = %v, want context.DeadlineExceeded", err)
	}
}

func TestFilesystemResourcesEmptyBodyAndFallbackStatusCodes(t *testing.T) {
	for _, fallbackCode := range []int{
		http.StatusMethodNotAllowed,
		http.StatusUnsupportedMediaType,
		http.StatusUnprocessableEntity,
	} {
		fallbackCode := fallbackCode
		t.Run(http.StatusText(fallbackCode), func(t *testing.T) {
			var postCount, getCount atomic.Int32
			svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v2/filesystem/resources" {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				switch r.Method {
				case http.MethodPost:
					postCount.Add(1)
					body, _ := io.ReadAll(r.Body)
					if len(body) != 0 {
						t.Errorf("POST /filesystem/resources body = %q, want empty body", string(body))
					}
					writeJSON(t, w, fallbackCode, Problem{
						Status: fallbackCode,
						Title:  http.StatusText(fallbackCode),
					})
				case http.MethodGet:
					getCount.Add(1)
					writeJSON(t, w, http.StatusOK, testFilesystemResources)
				default:
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
			}))

			got, err := svc.Client("").FilesystemResources(context.Background())
			if err != nil {
				t.Fatalf("FilesystemResources failed on %d fallback: %v", fallbackCode, err)
			}
			if len(got) != len(testFilesystemResources) {
				t.Fatalf("len(got) = %d, want %d", len(got), len(testFilesystemResources))
			}
			if postCount.Load() != 1 || getCount.Load() != 1 {
				t.Fatalf("counts = (post=%d, get=%d), want (1, 1)", postCount.Load(), getCount.Load())
			}
		})
	}
}

func TestResolveScratchBaseRejectsNumericUIDFromWhoAmIFallback(t *testing.T) {
	svc, _ := newTestService(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/filesystem/resources":
			writeJSON(t, w, http.StatusOK, testFilesystemResources)
		case "/api/v2/storage/locations/43d8f6c0-f900-48ce-b267-73714103f4ac":
			writeJSON(t, w, http.StatusNotImplemented, Problem{Status: 501, Title: "Not Implemented"})
		case "/api/v2/account/whoami":
			writeJSON(t, w, http.StatusOK, WhoAmI{Username: "12345"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	_, err := svc.Client("tok").ResolveScratchBase(context.Background())
	if err == nil || !strings.Contains(err.Error(), "numeric UID") {
		t.Fatalf("ResolveScratchBase error = %v, want numeric UID error", err)
	}
}
