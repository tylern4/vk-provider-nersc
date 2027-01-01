package iri

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const maxErrorResponseBytes = 64 * 1024

var validUsernamePattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// ServiceOption configures a Service.
type ServiceOption func(*serviceConfig)

type serviceConfig struct {
	httpClient       *http.Client
	resourceCacheTTL time.Duration
	taskPollInitial  time.Duration
	taskPollMax      time.Duration
	taskWaitTimeout  time.Duration
	retryInitial     time.Duration
	retryMax         time.Duration
	retryMaxAttempts int
	now              func() time.Time
}

// WithHTTPClient overrides the shared HTTP client used by the Service.
func WithHTTPClient(hc *http.Client) ServiceOption {
	return func(cfg *serviceConfig) {
		if hc != nil {
			cfg.httpClient = hc
		}
	}
}

// WithResourceCacheTTL sets the TTL for cached compute and filesystem resource discovery.
func WithResourceCacheTTL(ttl time.Duration) ServiceOption {
	return func(cfg *serviceConfig) {
		if ttl > 0 {
			cfg.resourceCacheTTL = ttl
		}
	}
}

// WithTaskPollBackoff sets the initial and maximum poll intervals for WaitForTask.
func WithTaskPollBackoff(initial, maxInterval time.Duration) ServiceOption {
	return func(cfg *serviceConfig) {
		if initial > 0 {
			cfg.taskPollInitial = initial
		}
		if maxInterval > 0 {
			cfg.taskPollMax = maxInterval
		}
	}
}

// WithTaskWaitTimeout sets the default maximum duration WaitForTask polls an async
// task when the caller's context has no shorter deadline.
func WithTaskWaitTimeout(timeout time.Duration) ServiceOption {
	return func(cfg *serviceConfig) {
		if timeout > 0 {
			cfg.taskWaitTimeout = timeout
		}
	}
}

// WithRetryBackoff sets the backoff parameters and maximum total attempts for transient HTTP errors.
func WithRetryBackoff(initial, maxInterval time.Duration, maxAttempts int) ServiceOption {
	return func(cfg *serviceConfig) {
		if initial > 0 {
			cfg.retryInitial = initial
		}
		if maxInterval > 0 {
			cfg.retryMax = maxInterval
		}
		if maxAttempts >= 1 {
			cfg.retryMaxAttempts = maxAttempts
		}
	}
}

// WithClock overrides the clock function used for resource cache expiration.
func WithClock(now func() time.Time) ServiceOption {
	return func(cfg *serviceConfig) {
		if now != nil {
			cfg.now = now
		}
	}
}

// Service holds shared IRI API state across per-Pod tokens, including a shared
// HTTP client, resource discovery cache, and per-token-SHA256 scratch base cache.
type Service struct {
	endpoint         string
	httpClient       *http.Client
	resources        *ResourceCache
	scratchMu        sync.RWMutex
	scratchCache     map[string]string
	configMu         sync.RWMutex
	taskPollInitial  time.Duration
	taskPollMax      time.Duration
	taskWaitTimeout  time.Duration
	retryInitial     time.Duration
	retryMax         time.Duration
	retryMaxAttempts int
}

// NewService constructs a validated IRI v2 Service. When endpoint is empty,
// DefaultEndpoint is used.
func NewService(endpoint string, opts ...ServiceOption) (*Service, error) {
	normalizedEndpoint, err := validateEndpoint(endpoint)
	if err != nil {
		return nil, err
	}

	cfg := serviceConfig{
		httpClient:       &http.Client{Timeout: DefaultHTTPTimeout},
		resourceCacheTTL: DefaultResourceCacheTTL,
		taskPollInitial:  defaultTaskPollInitial,
		taskPollMax:      defaultTaskPollMax,
		taskWaitTimeout:  DefaultTaskWaitTimeout,
		retryInitial:     defaultRetryInitial,
		retryMax:         defaultRetryMax,
		retryMaxAttempts: defaultRetryMaxTry,
		now:              time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.taskPollMax < cfg.taskPollInitial {
		cfg.taskPollMax = cfg.taskPollInitial
	}
	if cfg.retryMax < cfg.retryInitial {
		cfg.retryMax = cfg.retryInitial
	}

	return &Service{
		endpoint:         normalizedEndpoint,
		httpClient:       cfg.httpClient,
		resources:        NewResourceCache(cfg.resourceCacheTTL, cfg.now),
		scratchCache:     make(map[string]string),
		taskPollInitial:  cfg.taskPollInitial,
		taskPollMax:      cfg.taskPollMax,
		taskWaitTimeout:  cfg.taskWaitTimeout,
		retryInitial:     cfg.retryInitial,
		retryMax:         cfg.retryMax,
		retryMaxAttempts: cfg.retryMaxAttempts,
	}, nil
}

func validateEndpoint(endpoint string) (string, error) {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		endpoint = DefaultEndpoint
	}
	endpoint = strings.TrimRight(endpoint, "/")
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("invalid IRI endpoint %q: %w", endpoint, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("invalid IRI endpoint %q: scheme must be http or https", endpoint)
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("invalid IRI endpoint %q: host is required", endpoint)
	}
	return endpoint, nil
}

// Endpoint returns the normalized base URL of the Service.
func (s *Service) Endpoint() string {
	if s == nil {
		return ""
	}
	return s.endpoint
}

// Client returns a lightweight Client bound to token that shares s's HTTP client and caches.
func (s *Service) Client(token string) *Client {
	return &Client{
		Endpoint: s.endpoint,
		Token:    strings.TrimSpace(token),
		service:  s,
	}
}

func (s *Service) getScratchPath(tokenSHA string) (string, bool) {
	if s == nil || tokenSHA == "" {
		return "", false
	}
	s.scratchMu.RLock()
	defer s.scratchMu.RUnlock()
	val, ok := s.scratchCache[tokenSHA]
	return val, ok && val != ""
}

func (s *Service) setScratchPath(tokenSHA, scratchPath string) {
	if s == nil || tokenSHA == "" || scratchPath == "" {
		return
	}
	s.scratchMu.Lock()
	defer s.scratchMu.Unlock()
	s.scratchCache[tokenSHA] = scratchPath
}

// InvalidateScratchCache clears the per-token-SHA256 scratch base cache.
func (s *Service) InvalidateScratchCache() {
	if s == nil {
		return
	}
	s.scratchMu.Lock()
	defer s.scratchMu.Unlock()
	s.scratchCache = make(map[string]string)
}

// Client is a token-scoped IRI Facility API v2 client.
type Client struct {
	Endpoint string
	Token    string

	service *Service
	initErr error
}

// New creates a standalone Client for endpoint and token. When endpoint is empty,
// DefaultEndpoint is used.
func New(endpoint, token string) *Client {
	svc, err := NewService(endpoint)
	if err != nil {
		return &Client{
			Endpoint: strings.TrimRight(strings.TrimSpace(endpoint), "/"),
			Token:    strings.TrimSpace(token),
			initErr:  err,
		}
	}
	return svc.Client(token)
}

// SetHTTPClient overrides the HTTP client on this Client's underlying Service.
func (c *Client) SetHTTPClient(hc *http.Client) {
	if c == nil || c.service == nil || hc == nil {
		return
	}
	c.service.configMu.Lock()
	defer c.service.configMu.Unlock()
	c.service.httpClient = hc
}

// SetTaskPollBackoff configures the initial and maximum poll intervals for WaitForTask.
func (c *Client) SetTaskPollBackoff(initial, maxInterval time.Duration) {
	if c == nil || c.service == nil {
		return
	}
	c.service.configMu.Lock()
	defer c.service.configMu.Unlock()
	if initial > 0 {
		c.service.taskPollInitial = initial
	}
	if maxInterval > 0 {
		c.service.taskPollMax = maxInterval
	}
	if c.service.taskPollMax < c.service.taskPollInitial {
		c.service.taskPollMax = c.service.taskPollInitial
	}
}

// SetTaskWaitTimeout configures the default maximum duration WaitForTask polls an
// async task when the caller's context has no shorter deadline.
func (c *Client) SetTaskWaitTimeout(timeout time.Duration) {
	if c == nil || c.service == nil || timeout <= 0 {
		return
	}
	c.service.configMu.Lock()
	defer c.service.configMu.Unlock()
	c.service.taskWaitTimeout = timeout
}

// SetRetryBackoff configures the retry backoff and max total attempts for transient HTTP errors.
func (c *Client) SetRetryBackoff(initial, maxInterval time.Duration, maxAttempts int) {
	if c == nil || c.service == nil {
		return
	}
	c.service.configMu.Lock()
	defer c.service.configMu.Unlock()
	if initial > 0 {
		c.service.retryInitial = initial
	}
	if maxInterval > 0 {
		c.service.retryMax = maxInterval
	}
	if c.service.retryMax < c.service.retryInitial {
		c.service.retryMax = c.service.retryInitial
	}
	if maxAttempts >= 1 {
		c.service.retryMaxAttempts = maxAttempts
	}
}

// GetFacility queries the public GET /facility endpoint.
func (c *Client) GetFacility(ctx context.Context) (Facility, error) {
	var out Facility
	if err := c.doJSON(ctx, requestSpec{
		method:      http.MethodGet,
		path:        "facility",
		requireAuth: false,
		retryable:   true,
	}, &out); err != nil {
		return Facility{}, fmt.Errorf("get facility: %w", err)
	}
	return out, nil
}

// StatusResources queries the public GET /status/resources endpoint.
func (c *Client) StatusResources(ctx context.Context) ([]Resource, error) {
	var out []Resource
	if err := c.doJSON(ctx, requestSpec{
		method:      http.MethodGet,
		path:        "status/resources",
		requireAuth: false,
		retryable:   true,
	}, &out); err != nil {
		return nil, fmt.Errorf("get status resources: %w", err)
	}
	return out, nil
}

// WhoAmI returns the authenticated user's NERSC username via GET /account/whoami.
func (c *Client) WhoAmI(ctx context.Context) (string, error) {
	if _, err := c.requireToken(); err != nil {
		return "", err
	}
	var out WhoAmI
	if err := c.doJSON(ctx, requestSpec{
		method:      http.MethodGet,
		path:        "account/whoami",
		requireAuth: true,
		retryable:   true,
	}, &out); err != nil {
		return "", fmt.Errorf("whoami: %w", err)
	}
	username := strings.TrimSpace(out.Username)
	if username == "" || username == "." || username == ".." || !validUsernamePattern.MatchString(username) {
		return "", fmt.Errorf("whoami returned invalid username %q", out.Username)
	}
	return username, nil
}

// StorageLocations queries GET /storage/locations/{resource_id} with optional logicalPath filter.
func (c *Client) StorageLocations(ctx context.Context, resourceSelector, logicalPath string) ([]StorageInstance, error) {
	if _, err := c.requireToken(); err != nil {
		return nil, err
	}

	query := url.Values{}
	if lp := strings.TrimSpace(logicalPath); lp != "" {
		query.Set("logicalpath", lp)
	}

	var out []StorageInstance
	fetchFor := func(res Resource) error {
		return c.doJSON(ctx, requestSpec{
			method:      http.MethodGet,
			path:        "storage/locations/" + url.PathEscape(res.ID),
			query:       query,
			requireAuth: true,
			retryable:   true,
		}, &out)
	}
	err := c.withFilesystemResource(ctx, resourceSelector, "", fetchFor)
	if err != nil && strings.TrimSpace(resourceSelector) != "" && !strings.EqualFold(strings.TrimSpace(resourceSelector), "perlmutter") && strings.Contains(err.Error(), "not found (available:") {
		err = c.withComputeResource(ctx, resourceSelector, fetchFor)
	}
	if err != nil {
		return nil, fmt.Errorf("get storage locations: %w", err)
	}
	return out, nil
}

// ResolveScratchBase resolves and caches the concrete Perlmutter scratch base path
// ("<scratch_root>/vk-provider-nersc") for this Client's token. It first queries
// StorageLocations(ctx, "scratch", "scratch"), falling back to WhoAmI(ctx) on
// 501/404/error/empty responses.
func (c *Client) ResolveScratchBase(ctx context.Context) (string, error) {
	tok, err := c.requireToken()
	if err != nil {
		return "", err
	}
	cacheKey := hashToken(tok)
	if c.service != nil {
		if cached, ok := c.service.getScratchPath(cacheKey); ok {
			return cached, nil
		}
	}

	instances, err := c.StorageLocations(ctx, "scratch", "scratch")
	if err == nil {
		if scratchRoot := pickWritableScratchRoot(instances); scratchRoot != "" {
			resolved := path.Join(scratchRoot, "vk-provider-nersc")
			if c.service != nil {
				c.service.setScratchPath(cacheKey, resolved)
			}
			return resolved, nil
		}
	} else if ctx != nil && ctx.Err() != nil {
		return "", ctx.Err()
	}

	username, err := c.WhoAmI(ctx)
	if err != nil {
		return "", fmt.Errorf("resolve scratch base via whoami fallback: %w", err)
	}
	if isNumericIdentifier(username) {
		return "", fmt.Errorf("resolve scratch base: storage/locations was unavailable and whoami returned numeric UID %q instead of a POSIX username; set nersc.iri/scratchBase or IRI_SCRATCH_BASE", username)
	}
	resolved := fmt.Sprintf("/pscratch/sd/%c/%s/vk-provider-nersc", username[0], username)
	if c.service != nil {
		c.service.setScratchPath(cacheKey, resolved)
	}
	return resolved, nil
}

func isNumericIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func pickWritableScratchRoot(instances []StorageInstance) string {
	// First pass: prefer explicit logical_name == "scratch".
	for _, inst := range instances {
		p := strings.TrimSpace(inst.Path)
		if inst.Access.Write && strings.EqualFold(inst.LogicalName, "scratch") && path.IsAbs(p) && !strings.Contains(p, "$") {
			return p
		}
	}
	// Second pass: any writable absolute path returned by the filtered query.
	for _, inst := range instances {
		p := strings.TrimSpace(inst.Path)
		if inst.Access.Write && path.IsAbs(p) && !strings.Contains(p, "$") {
			return p
		}
	}
	return ""
}

// SubmitJob submits a PSIJ JobSpec via POST /compute/job/{resource_id}.
// When idempotencyKey is non-empty, it sends the Idempotency-Key header and
// automatically retries once without the header if the server returns 501 Not Implemented.
func (c *Client) SubmitJob(ctx context.Context, resourceSelector string, spec JobSpec, idempotencyKey string) (Job, error) {
	if _, err := c.requireToken(); err != nil {
		return Job{}, err
	}
	payload, err := json.Marshal(spec)
	if err != nil {
		return Job{}, fmt.Errorf("encode job spec: %w", err)
	}

	idempotencyKey = strings.TrimSpace(idempotencyKey)
	var job Job
	err = c.withComputeResource(ctx, resourceSelector, func(res Resource) error {
		endpointPath := "compute/job/" + url.PathEscape(res.ID)
		headers := map[string]string{
			"Content-Type": "application/json",
		}
		if idempotencyKey != "" {
			headers["Idempotency-Key"] = idempotencyKey
		}

		submitErr := c.doJSON(ctx, requestSpec{
			method:         http.MethodPost,
			path:           endpointPath,
			headers:        headers,
			bodyBytes:      payload,
			requireAuth:    true,
			retryable:      idempotencyKey != "",
			acceptedStatus: []int{http.StatusOK, http.StatusCreated},
		}, &job)
		if idempotencyKey != "" && IsStatus(submitErr, http.StatusNotImplemented) {
			submitErr = c.doJSON(ctx, requestSpec{
				method:         http.MethodPost,
				path:           endpointPath,
				headers:        map[string]string{"Content-Type": "application/json"},
				bodyBytes:      payload,
				requireAuth:    true,
				retryable:      false,
				acceptedStatus: []int{http.StatusOK, http.StatusCreated},
			}, &job)
		}
		return submitErr
	})
	if err != nil {
		return Job{}, fmt.Errorf("submit job: %w", err)
	}
	if strings.TrimSpace(job.ID) == "" {
		return Job{}, fmt.Errorf("submit job response missing job id")
	}
	return job, nil
}

// GetJob retrieves an IRI job via GET /compute/status/{resource_id}/{job_id}.
func (c *Client) GetJob(ctx context.Context, resourceSelector, jobID string, includeSpec bool) (Job, error) {
	if _, err := c.requireToken(); err != nil {
		return Job{}, err
	}
	jobID = strings.TrimSpace(jobID)
	if jobID == "" {
		return Job{}, fmt.Errorf("job id is required")
	}

	query := url.Values{}
	query.Set("historical", "true")
	query.Set("include_spec", strconv.FormatBool(includeSpec))

	var job Job
	err := c.withComputeResource(ctx, resourceSelector, func(res Resource) error {
		return c.doJSON(ctx, requestSpec{
			method:      http.MethodGet,
			path:        fmt.Sprintf("compute/status/%s/%s", url.PathEscape(res.ID), url.PathEscape(jobID)),
			query:       query,
			requireAuth: true,
			retryable:   true,
		}, &job)
	})
	if err != nil {
		return Job{}, fmt.Errorf("get job %s: %w", jobID, err)
	}
	return job, nil
}

// GetJobStatus fetches and normalizes the status of jobID.
func (c *Client) GetJobStatus(ctx context.Context, resourceSelector, jobID string) (JobStatusInfo, error) {
	job, err := c.GetJob(ctx, resourceSelector, jobID, true)
	if err != nil {
		return JobStatusInfo{}, err
	}

	var info JobStatusInfo
	if job.Status != nil {
		info.RawState = string(job.Status.State)
		info.ExitCode = job.Status.ExitCode
		info.Message = job.Status.Message
	}
	info.State = normalizeIRIJobState(info.RawState, info.ExitCode)
	info.StdoutPath = extractJobStdoutPath(job)
	return info, nil
}

func normalizeIRIJobState(rawState string, exitCode *int) string {
	normalized := strings.ToLower(strings.TrimSpace(rawState))
	switch normalized {
	case "", string(JobStateNew), string(JobStateQueued), string(JobStateHeld):
		return "pending"
	case string(JobStateActive):
		return "running"
	case string(JobStateCompleted):
		if exitCode == nil || *exitCode == 0 {
			return "completed"
		}
		return "failed"
	case string(JobStateFailed), string(JobStateCanceled), "cancelled":
		return "failed"
	default:
		return normalized
	}
}

func extractJobStdoutPath(job Job) string {
	if job.JobSpec != nil {
		if p := strings.TrimSpace(job.JobSpec.StdoutPath); p != "" {
			return p
		}
	}
	if job.Status != nil && job.Status.MetaData != nil {
		if p := stdoutFromMap(job.Status.MetaData); p != "" {
			return p
		}
	}
	if job.Attributes != nil {
		if p := stdoutFromMap(job.Attributes); p != "" {
			return p
		}
	}
	return ""
}

func stdoutFromMap(m map[string]any) string {
	for _, key := range []string{"stdout", "StdOut", "stdoutPath", "StdoutPath", "stdout_path", "stdoutpath"} {
		if v := strings.TrimSpace(stringFromAny(m[key])); v != "" {
			return v
		}
	}
	for _, key := range []string{"admincomment", "AdminComment"} {
		if raw := strings.TrimSpace(stringFromAny(m[key])); raw != "" {
			var parsed struct {
				StdoutPath string `json:"stdoutPath"`
			}
			if json.Unmarshal([]byte(raw), &parsed) == nil && strings.TrimSpace(parsed.StdoutPath) != "" {
				return strings.TrimSpace(parsed.StdoutPath)
			}
		}
	}
	return ""
}

// CancelJob cancels jobID via DELETE /compute/cancel/{resource_id}/{job_id}.
// If the server returns 404, 409, or 422 and GetJob reports the job is already
// in a terminal state, CancelJob returns nil.
func (c *Client) CancelJob(ctx context.Context, resourceSelector, jobID string) error {
	if _, err := c.requireToken(); err != nil {
		return err
	}
	jobID = strings.TrimSpace(jobID)
	if jobID == "" {
		return fmt.Errorf("job id is required")
	}

	err := c.withComputeResource(ctx, resourceSelector, func(res Resource) error {
		return c.doJSON(ctx, requestSpec{
			method:         http.MethodDelete,
			path:           fmt.Sprintf("compute/cancel/%s/%s", url.PathEscape(res.ID), url.PathEscape(jobID)),
			requireAuth:    true,
			retryable:      true,
			acceptedStatus: []int{http.StatusNoContent, http.StatusOK, http.StatusAccepted},
		}, nil)
	})
	if err == nil {
		return nil
	}
	if IsStatus(err, http.StatusNotFound, http.StatusConflict, http.StatusUnprocessableEntity) {
		if job, getErr := c.GetJob(ctx, resourceSelector, jobID, false); getErr == nil && job.Status != nil && IsTerminalJobState(job.Status.State) {
			return nil
		}
	}
	return fmt.Errorf("cancel job %s: %w", jobID, err)
}

// GetTask retrieves a single async task via GET /task/{task_id}.
func (c *Client) GetTask(ctx context.Context, taskID string) (Task, error) {
	if _, err := c.requireToken(); err != nil {
		return Task{}, err
	}
	taskID = strings.TrimSpace(taskID)
	if taskID == "" {
		return Task{}, fmt.Errorf("task id is required")
	}

	var task Task
	if err := c.doJSON(ctx, requestSpec{
		method:      http.MethodGet,
		path:        "task/" + url.PathEscape(taskID),
		requireAuth: true,
		retryable:   true,
	}, &task); err != nil {
		return Task{}, fmt.Errorf("get task %s: %w", taskID, err)
	}
	return task, nil
}

// WaitForTask polls GET /task/{task_id} with exponential backoff until the task
// reaches a terminal state ("completed", "failed", or "canceled"). Even when
// status is "completed", WaitForTask inspects task.Result["error"] and returns
// an error if non-empty.
func (c *Client) WaitForTask(ctx context.Context, taskID string) (Task, error) {
	if _, err := c.requireToken(); err != nil {
		return Task{}, err
	}
	taskID = strings.TrimSpace(taskID)
	if taskID == "" {
		return Task{}, fmt.Errorf("task id is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if waitTimeout := c.taskWaitTimeout(); waitTimeout > 0 {
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > waitTimeout {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, waitTimeout)
			defer cancel()
		}
	}

	delay, maxDelay := c.taskPollBackoff()
	for {
		task, err := c.GetTask(ctx, taskID)
		if err != nil {
			return Task{}, err
		}
		status := strings.ToLower(strings.TrimSpace(string(task.Status)))
		switch status {
		case string(TaskStatusCompleted):
			if errMsg := extractTaskError(task.Result); errMsg != "" {
				return task, fmt.Errorf("IRI task %s failed: %s", taskID, errMsg)
			}
			return task, nil
		case string(TaskStatusFailed), string(TaskStatusCanceled), "cancelled":
			errMsg := extractTaskError(task.Result)
			if errMsg == "" {
				errMsg = summarizeTaskResult(task.Result)
			}
			if errMsg != "" {
				return task, fmt.Errorf("IRI task %s %s: %s", taskID, status, errMsg)
			}
			return task, fmt.Errorf("IRI task %s %s", taskID, status)
		}

		if err := sleepWithContext(ctx, delay); err != nil {
			return Task{}, fmt.Errorf("wait for task %s: %w", taskID, err)
		}
		delay *= 2
		if delay > maxDelay {
			delay = maxDelay
		}
	}
}

func extractTaskError(result map[string]any) string {
	if len(result) == 0 {
		return ""
	}
	raw, exists := result["error"]
	if !exists || raw == nil {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case bool:
		if v {
			return "unknown task error"
		}
		return ""
	case map[string]any:
		if len(v) == 0 {
			return ""
		}
		for _, k := range []string{"detail", "message", "error", "title"} {
			if msg := strings.TrimSpace(stringFromAny(v[k])); msg != "" {
				return msg
			}
		}
		if b, err := json.Marshal(v); err == nil {
			return string(b)
		}
		return fmt.Sprintf("%v", v)
	case []any:
		if len(v) == 0 {
			return ""
		}
		if b, err := json.Marshal(v); err == nil {
			return string(b)
		}
		return fmt.Sprintf("%v", v)
	default:
		s := strings.TrimSpace(fmt.Sprintf("%v", v))
		if s == "" || s == "0" || s == "<nil>" {
			return ""
		}
		return s
	}
}

func summarizeTaskResult(result map[string]any) string {
	if len(result) == 0 {
		return ""
	}
	for _, k := range []string{"stderr", "message", "detail"} {
		if msg := strings.TrimSpace(stringFromAny(result[k])); msg != "" {
			return msg
		}
	}
	if b, err := json.Marshal(result); err == nil {
		return string(b)
	}
	return ""
}

// Mkdir creates a directory on the target filesystem resource via POST /filesystem/mkdir/{resource_id}.
func (c *Client) Mkdir(ctx context.Context, resourceSelector, remotePath string, parent bool) error {
	if _, err := c.requireToken(); err != nil {
		return err
	}
	remotePath = strings.TrimSpace(remotePath)
	if remotePath == "" {
		return fmt.Errorf("remote path is required")
	}

	reqBody := struct {
		Path   string `json:"path"`
		Parent bool   `json:"parent"`
	}{
		Path:   remotePath,
		Parent: parent,
	}
	_, err := c.submitAndWaitFilesystemJSONTask(ctx, resourceSelector, remotePath, "mkdir", reqBody)
	if err != nil {
		return fmt.Errorf("mkdir %s: %w", remotePath, err)
	}
	return nil
}

// UploadFile uploads a small file (<= MaxInlineTransferBytes) via multipart POST /filesystem/upload/{resource_id}?path=...
func (c *Client) UploadFile(ctx context.Context, resourceSelector, remotePath, filename string, contents io.Reader) error {
	if _, err := c.requireToken(); err != nil {
		return err
	}
	remotePath = strings.TrimSpace(remotePath)
	if remotePath == "" {
		return fmt.Errorf("remote path is required")
	}
	if contents == nil {
		return fmt.Errorf("file contents are required")
	}
	filename = strings.TrimSpace(filename)
	if filename == "" {
		filename = path.Base(remotePath)
	}

	rawData, err := io.ReadAll(io.LimitReader(contents, MaxInlineTransferBytes+1))
	if err != nil {
		return fmt.Errorf("read upload contents: %w", err)
	}
	if int64(len(rawData)) > MaxInlineTransferBytes {
		return fmt.Errorf("upload %s exceeds IRI inline transfer limit of %d bytes (5 MiB)", remotePath, MaxInlineTransferBytes)
	}

	var multipartBuf bytes.Buffer
	writer := multipart.NewWriter(&multipartBuf)
	part, err := writer.CreateFormFile("file", filename)
	if err != nil {
		return fmt.Errorf("create multipart form file: %w", err)
	}
	if _, err := part.Write(rawData); err != nil {
		return fmt.Errorf("write multipart form file: %w", err)
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("close multipart form writer: %w", err)
	}
	multipartBytes := multipartBuf.Bytes()
	contentType := writer.FormDataContentType()

	query := url.Values{}
	query.Set("path", remotePath)

	var submitted TaskSubmitResponse
	err = c.withFilesystemResource(ctx, resourceSelector, remotePath, func(res Resource) error {
		return c.doJSON(ctx, requestSpec{
			method:         http.MethodPost,
			path:           "filesystem/upload/" + url.PathEscape(res.ID),
			query:          query,
			headers:        map[string]string{"Content-Type": contentType},
			bodyBytes:      multipartBytes,
			requireAuth:    true,
			retryable:      true,
			acceptedStatus: []int{http.StatusOK, http.StatusCreated},
		}, &submitted)
	})
	if err != nil {
		return fmt.Errorf("upload %s: %w", remotePath, err)
	}
	if strings.TrimSpace(submitted.TaskID) == "" {
		return fmt.Errorf("upload %s: response missing task_id", remotePath)
	}
	if _, err := c.WaitForTask(ctx, submitted.TaskID); err != nil {
		return fmt.Errorf("upload %s: %w", remotePath, err)
	}
	return nil
}

// ViewFile reads a byte window of remotePath via POST /filesystem/view/{resource_id}.
// Size is clamped to [1, MaxInlineTransferBytes] so size: 0 is never sent.
func (c *Client) ViewFile(ctx context.Context, resourceSelector, remotePath string, offset, size int64) (string, error) {
	if _, err := c.requireToken(); err != nil {
		return "", err
	}
	remotePath = strings.TrimSpace(remotePath)
	if remotePath == "" {
		return "", fmt.Errorf("remote path is required")
	}
	if offset < 0 {
		return "", fmt.Errorf("view offset must be >= 0, got %d", offset)
	}
	if size <= 0 || size > MaxInlineTransferBytes {
		size = MaxInlineTransferBytes
	}

	reqBody := struct {
		Path   string `json:"path"`
		Offset int64  `json:"offset"`
		Size   int64  `json:"size"`
	}{
		Path:   remotePath,
		Offset: offset,
		Size:   size,
	}
	task, err := c.submitAndWaitFilesystemJSONTask(ctx, resourceSelector, remotePath, "view", reqBody)
	if err != nil {
		return "", fmt.Errorf("view %s: %w", remotePath, err)
	}
	return extractTextOutput(task.Result), nil
}

// TailFile reads the end of remotePath via POST /filesystem/tail/{resource_id},
// enforcing the OpenAPI v2 oneOf constraint between lines and bytes. When both
// lines and bytesCount are nil, lines defaults to 1000.
func (c *Client) TailFile(ctx context.Context, resourceSelector, remotePath string, lines *int64, bytesCount *int64) (string, error) {
	if _, err := c.requireToken(); err != nil {
		return "", err
	}
	remotePath = strings.TrimSpace(remotePath)
	if remotePath == "" {
		return "", fmt.Errorf("remote path is required")
	}
	if lines != nil && bytesCount != nil {
		return "", fmt.Errorf("tail %s: lines and bytes are mutually exclusive", remotePath)
	}
	if lines == nil && bytesCount == nil {
		defaultLines := int64(1000)
		lines = &defaultLines
	}
	if lines != nil && *lines < 1 {
		return "", fmt.Errorf("tail %s: lines must be >= 1, got %d", remotePath, *lines)
	}
	if bytesCount != nil && *bytesCount < 1 {
		return "", fmt.Errorf("tail %s: bytes must be >= 1, got %d", remotePath, *bytesCount)
	}

	reqBody := struct {
		Path  string `json:"path"`
		Lines *int64 `json:"lines,omitempty"`
		Bytes *int64 `json:"bytes,omitempty"`
	}{
		Path:  remotePath,
		Lines: lines,
		Bytes: bytesCount,
	}
	task, err := c.submitAndWaitFilesystemJSONTask(ctx, resourceSelector, remotePath, "tail", reqBody)
	if err != nil {
		return "", fmt.Errorf("tail %s: %w", remotePath, err)
	}
	return extractTextOutput(task.Result), nil
}

// StatFile retrieves metadata for remotePath via POST /filesystem/stat/{resource_id}.
func (c *Client) StatFile(ctx context.Context, resourceSelector, remotePath string) (FileStat, error) {
	if _, err := c.requireToken(); err != nil {
		return FileStat{}, err
	}
	remotePath = strings.TrimSpace(remotePath)
	if remotePath == "" {
		return FileStat{}, fmt.Errorf("remote path is required")
	}

	reqBody := struct {
		Path        string `json:"path"`
		Dereference bool   `json:"dereference"`
	}{
		Path:        remotePath,
		Dereference: false,
	}
	task, err := c.submitAndWaitFilesystemJSONTask(ctx, resourceSelector, remotePath, "stat", reqBody)
	if err != nil {
		return FileStat{}, fmt.Errorf("stat %s: %w", remotePath, err)
	}
	return decodeFileStat(remotePath, task.Result)
}

// DownloadFile downloads a small file (<= MaxInlineTransferBytes) via POST /filesystem/download/{resource_id}.
func (c *Client) DownloadFile(ctx context.Context, resourceSelector, remotePath string) ([]byte, error) {
	if _, err := c.requireToken(); err != nil {
		return nil, err
	}
	remotePath = strings.TrimSpace(remotePath)
	if remotePath == "" {
		return nil, fmt.Errorf("remote path is required")
	}

	reqBody := struct {
		Path string `json:"path"`
	}{
		Path: remotePath,
	}
	task, err := c.submitAndWaitFilesystemJSONTask(ctx, resourceSelector, remotePath, "download", reqBody)
	if err != nil {
		return nil, fmt.Errorf("download %s: %w", remotePath, err)
	}
	data, err := extractDownloadPayload(task.Result)
	if err != nil {
		return nil, fmt.Errorf("download %s: %w", remotePath, err)
	}
	return data, nil
}

// Remove deletes a file or directory via POST /filesystem/rm/{resource_id}.
func (c *Client) Remove(ctx context.Context, resourceSelector, remotePath string) error {
	if _, err := c.requireToken(); err != nil {
		return err
	}
	remotePath = strings.TrimSpace(remotePath)
	if remotePath == "" {
		return fmt.Errorf("remote path is required")
	}

	reqBody := struct {
		Path string `json:"path"`
	}{
		Path: remotePath,
	}
	if _, err := c.submitAndWaitFilesystemJSONTask(ctx, resourceSelector, remotePath, "rm", reqBody); err != nil {
		return fmt.Errorf("remove %s: %w", remotePath, err)
	}
	return nil
}

func (c *Client) submitAndWaitFilesystemJSONTask(ctx context.Context, resourceSelector, remotePath, op string, body any) (Task, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return Task{}, fmt.Errorf("encode %s request: %w", op, err)
	}
	var submitted TaskSubmitResponse
	err = c.withFilesystemResource(ctx, resourceSelector, remotePath, func(res Resource) error {
		return c.doJSON(ctx, requestSpec{
			method:         http.MethodPost,
			path:           fmt.Sprintf("filesystem/%s/%s", op, url.PathEscape(res.ID)),
			headers:        map[string]string{"Content-Type": "application/json"},
			bodyBytes:      payload,
			requireAuth:    true,
			retryable:      true,
			acceptedStatus: []int{http.StatusOK, http.StatusCreated},
		}, &submitted)
	})
	if err != nil {
		return Task{}, err
	}
	if strings.TrimSpace(submitted.TaskID) == "" {
		return Task{}, fmt.Errorf("%s response missing task_id", op)
	}
	return c.WaitForTask(ctx, submitted.TaskID)
}

func extractTextOutput(result map[string]any) string {
	if len(result) == 0 {
		return ""
	}
	out, exists := result["output"]
	if !exists || out == nil {
		if s, ok := result["content"].(string); ok {
			return s
		}
		return ""
	}
	switch v := out.(type) {
	case string:
		return v
	case map[string]any:
		for _, k := range []string{"content", "data", "output", "text"} {
			if raw, ok := v[k]; ok {
				if raw == nil {
					return ""
				}
				if s, ok := raw.(string); ok {
					return s
				}
			}
		}
		if lines, ok := v["lines"].([]any); ok {
			parts := make([]string, 0, len(lines))
			for _, line := range lines {
				parts = append(parts, stringFromAny(line))
			}
			return strings.Join(parts, "\n")
		}
	}
	return ""
}

func extractDownloadPayload(result map[string]any) ([]byte, error) {
	if len(result) == 0 {
		return []byte{}, nil
	}
	topBinary := boolFromAny(result["is_binary"])
	topBase64 := strings.EqualFold(strings.TrimSpace(stringFromAny(result["encoding"])), "base64")

	out, hasOutput := result["output"]
	if !hasOutput {
		// Fall back to checking top-level result map if output wrapper is absent.
		return extractDownloadFromMap(result, topBinary, topBase64)
	}
	if out == nil {
		return []byte{}, nil
	}

	switch v := out.(type) {
	case string:
		if topBinary || topBase64 {
			return decodeBase64String(v)
		}
		return []byte(v), nil
	case map[string]any:
		return extractDownloadFromMap(v, topBinary, topBase64)
	default:
		return nil, fmt.Errorf("unexpected download output type %T", out)
	}
}

func extractDownloadFromMap(m map[string]any, parentBinary, parentBase64 bool) ([]byte, error) {
	isBinary := parentBinary || boolFromAny(m["is_binary"])
	isBase64 := parentBase64 || strings.EqualFold(strings.TrimSpace(stringFromAny(m["encoding"])), "base64")

	for _, k := range []string{"content_base64", "base64", "data_base64"} {
		if raw, ok := m[k]; ok && raw != nil {
			s, ok := raw.(string)
			if !ok {
				return nil, fmt.Errorf("expected string in %q, got %T", k, raw)
			}
			return decodeBase64String(s)
		}
	}

	for _, k := range []string{"content", "data", "file"} {
		if raw, ok := m[k]; ok {
			if raw == nil {
				return []byte{}, nil
			}
			s, ok := raw.(string)
			if !ok {
				return nil, fmt.Errorf("expected string in %q, got %T", k, raw)
			}
			if isBinary || isBase64 {
				return decodeBase64String(s)
			}
			return []byte(s), nil
		}
	}

	return []byte{}, nil
}

func decodeBase64String(s string) ([]byte, error) {
	cleaned := strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == ' ' || r == '\t' {
			return -1
		}
		return r
	}, s)
	if cleaned == "" {
		return []byte{}, nil
	}
	if data, err := base64.StdEncoding.DecodeString(cleaned); err == nil {
		return data, nil
	}
	data, err := base64.RawStdEncoding.DecodeString(strings.TrimRight(cleaned, "="))
	if err != nil {
		return nil, fmt.Errorf("decode base64 download payload: %w", err)
	}
	return data, nil
}

func decodeFileStat(remotePath string, result map[string]any) (FileStat, error) {
	statMap := result
	if len(result) > 0 {
		if out, ok := result["output"]; ok && out != nil {
			switch v := out.(type) {
			case map[string]any:
				statMap = v
			case string:
				var parsed map[string]any
				if json.Unmarshal([]byte(v), &parsed) == nil && len(parsed) > 0 {
					statMap = parsed
				}
			}
		}
	}
	if statMap == nil {
		statMap = map[string]any{}
	}

	fs := FileStat{
		Path: remotePath,
		Raw:  statMap,
	}
	if p := strings.TrimSpace(firstNonEmptyString(statMap, "path", "name")); p != "" {
		fs.Path = p
	}
	fs.Size = int64FromAny(firstMapValue(statMap, "size", "st_size"))
	fs.UID = int(int64FromAny(firstMapValue(statMap, "uid", "st_uid")))
	fs.GID = int(int64FromAny(firstMapValue(statMap, "gid", "st_gid")))
	fs.Owner = strings.TrimSpace(firstNonEmptyString(statMap, "owner", "user"))
	fs.Group = strings.TrimSpace(firstNonEmptyString(statMap, "group"))
	fs.ModTime = float64FromAny(firstMapValue(statMap, "mtime", "st_mtime"))
	fs.AccessTime = float64FromAny(firstMapValue(statMap, "atime", "st_atime"))
	fs.ChangeTime = float64FromAny(firstMapValue(statMap, "ctime", "st_ctime"))
	fs.Type = strings.TrimSpace(firstNonEmptyString(statMap, "type", "file_type"))

	if rawMode := firstMapValue(statMap, "mode", "st_mode", "permissions"); rawMode != nil {
		switch m := rawMode.(type) {
		case string:
			fs.Mode = strings.TrimSpace(m)
		default:
			numMode := int64FromAny(m)
			if numMode > 0 {
				fs.Mode = fmt.Sprintf("0%o", numMode)
				if (numMode & 0170000) == 0040000 {
					fs.IsDir = true
				}
			}
		}
	}
	if boolFromAny(statMap["is_dir"]) || strings.EqualFold(fs.Type, "directory") || strings.EqualFold(fs.Type, "dir") || strings.HasPrefix(fs.Mode, "d") {
		fs.IsDir = true
	}
	return fs, nil
}

type requestSpec struct {
	method         string
	path           string
	query          url.Values
	headers        map[string]string
	bodyBytes      []byte
	requireAuth    bool
	retryable      bool
	acceptedStatus []int
}

func (c *Client) doJSON(ctx context.Context, spec requestSpec, out any) error {
	if c == nil {
		return fmt.Errorf("IRI client is nil")
	}
	if c.initErr != nil {
		return c.initErr
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var token string
	if spec.requireAuth {
		var err error
		token, err = c.requireToken()
		if err != nil {
			return err
		}
	} else {
		token = strings.TrimSpace(c.Token)
	}

	fullURL, err := c.buildURL(spec.path, spec.query)
	if err != nil {
		return err
	}

	httpClient := c.httpClient()
	delay, maxDelay, maxAttempts := c.retryConfig()
	if !spec.retryable {
		maxAttempts = 1
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		var bodyReader io.Reader
		if spec.bodyBytes != nil {
			bodyReader = bytes.NewReader(spec.bodyBytes)
		}

		req, err := http.NewRequestWithContext(ctx, spec.method, fullURL, bodyReader)
		if err != nil {
			return fmt.Errorf("create %s request for %s: %w", spec.method, fullURL, err)
		}
		req.Header.Set("Accept", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		for k, v := range spec.headers {
			req.Header.Set(k, v)
		}

		resp, err := httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("%s %s: %w", spec.method, fullURL, err)
		}

		if isAcceptedStatus(resp.StatusCode, spec.acceptedStatus) {
			if out == nil || resp.StatusCode == http.StatusNoContent {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				return nil
			}
			dec := json.NewDecoder(resp.Body)
			dec.UseNumber()
			decodeErr := dec.Decode(out)
			_ = resp.Body.Close()
			if decodeErr != nil {
				return fmt.Errorf("decode %s %s response: %w", spec.method, fullURL, decodeErr)
			}
			return nil
		}

		apiErr := parseAPIError(spec.method, fullURL, resp)
		_ = resp.Body.Close()
		lastErr = apiErr

		if attempt < maxAttempts && isTransientStatus(resp.StatusCode) {
			wait := delay
			if retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"), maxDelay); retryAfter > 0 {
				wait = retryAfter
			}
			if sleepErr := sleepWithContext(ctx, wait); sleepErr != nil {
				return sleepErr
			}
			delay *= 2
			if delay > maxDelay {
				delay = maxDelay
			}
			continue
		}
		return apiErr
	}
	return lastErr
}

func isAcceptedStatus(code int, accepted []int) bool {
	if len(accepted) == 0 {
		return code == http.StatusOK
	}
	for _, want := range accepted {
		if code == want {
			return true
		}
	}
	return false
}

func isTransientStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func parseRetryAfter(header string, capDuration time.Duration) time.Duration {
	header = strings.TrimSpace(header)
	if header == "" {
		return 0
	}
	secs, err := strconv.Atoi(header)
	if err != nil || secs <= 0 {
		return 0
	}
	d := time.Duration(secs) * time.Second
	if capDuration > 0 && d > capDuration {
		return capDuration
	}
	return d
}

func parseAPIError(method, fullURL string, resp *http.Response) *APIError {
	data, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorResponseBytes))
	bodyText := strings.TrimSpace(string(data))
	apiErr := &APIError{
		Method:     method,
		URL:        fullURL,
		StatusCode: resp.StatusCode,
		Status:     resp.Status,
		Body:       bodyText,
	}
	if len(data) > 0 {
		var prob Problem
		if json.Unmarshal(data, &prob) == nil && (prob.Title != "" || prob.Detail != "" || prob.Status > 0) {
			apiErr.Problem = &prob
		}
	}
	return apiErr
}

func (c *Client) requireToken() (string, error) {
	if c == nil {
		return "", fmt.Errorf("IRI client is nil")
	}
	tok := strings.TrimSpace(c.Token)
	if tok == "" {
		return "", fmt.Errorf("IRI bearer token is required")
	}
	return tok, nil
}

func (c *Client) buildURL(relPath string, query url.Values) (string, error) {
	endpoint := strings.TrimSpace(c.Endpoint)
	if endpoint == "" && c.service != nil {
		endpoint = c.service.endpoint
	}
	validated, err := validateEndpoint(endpoint)
	if err != nil {
		return "", err
	}
	full := validated + "/" + strings.TrimLeft(relPath, "/")
	if len(query) > 0 {
		full += "?" + query.Encode()
	}
	return full, nil
}

func (c *Client) httpClient() *http.Client {
	if c != nil && c.service != nil {
		c.service.configMu.RLock()
		hc := c.service.httpClient
		c.service.configMu.RUnlock()
		if hc != nil {
			return hc
		}
	}
	return &http.Client{Timeout: DefaultHTTPTimeout}
}

func (c *Client) taskPollBackoff() (time.Duration, time.Duration) {
	if c != nil && c.service != nil {
		c.service.configMu.RLock()
		defer c.service.configMu.RUnlock()
		return c.service.taskPollInitial, c.service.taskPollMax
	}
	return defaultTaskPollInitial, defaultTaskPollMax
}

func (c *Client) taskWaitTimeout() time.Duration {
	if c != nil && c.service != nil {
		c.service.configMu.RLock()
		defer c.service.configMu.RUnlock()
		if c.service.taskWaitTimeout > 0 {
			return c.service.taskWaitTimeout
		}
	}
	return DefaultTaskWaitTimeout
}

func (c *Client) retryConfig() (time.Duration, time.Duration, int) {
	if c != nil && c.service != nil {
		c.service.configMu.RLock()
		defer c.service.configMu.RUnlock()
		return c.service.retryInitial, c.service.retryMax, c.service.retryMaxAttempts
	}
	return defaultRetryInitial, defaultRetryMax, defaultRetryMaxTry
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(token)))
	return hex.EncodeToString(sum[:])
}

func firstMapValue(m map[string]any, keys ...string) any {
	for _, k := range keys {
		if v, ok := m[k]; ok && v != nil {
			return v
		}
	}
	return nil
}

func firstNonEmptyString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s := strings.TrimSpace(stringFromAny(m[k])); s != "" {
			return s
		}
	}
	return ""
}

func stringFromAny(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return x.String()
	default:
		return fmt.Sprintf("%v", x)
	}
}

func boolFromAny(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case string:
		b, err := strconv.ParseBool(strings.TrimSpace(x))
		return err == nil && b
	default:
		return false
	}
}

func int64FromAny(v any) int64 {
	switch x := v.(type) {
	case nil:
		return 0
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n
		}
		if f, err := x.Float64(); err == nil {
			return int64(f)
		}
		return 0
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 0, 64)
		if err == nil {
			return n
		}
		return 0
	default:
		return 0
	}
}

func float64FromAny(v any) float64 {
	switch x := v.(type) {
	case nil:
		return 0
	case float64:
		return x
	case int64:
		return float64(x)
	case int:
		return float64(x)
	case json.Number:
		f, _ := x.Float64()
		return f
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f
	default:
		return 0
	}
}
