package iri

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

// ResourceCache caches discovered compute and filesystem resources with a TTL.
type ResourceCache struct {
	mu                  sync.RWMutex
	ttl                 time.Duration
	now                 func() time.Time
	compute             []Resource
	computeExpiresAt    time.Time
	hasCompute          bool
	filesystem          []Resource
	filesystemExpiresAt time.Time
	hasFilesystem       bool
}

// NewResourceCache creates a thread-safe ResourceCache with the given TTL.
func NewResourceCache(ttl time.Duration, now func() time.Time) *ResourceCache {
	if ttl <= 0 {
		ttl = DefaultResourceCacheTTL
	}
	if now == nil {
		now = time.Now
	}
	return &ResourceCache{
		ttl: ttl,
		now: now,
	}
}

func (rc *ResourceCache) getCompute() ([]Resource, bool) {
	if rc == nil {
		return nil, false
	}
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	if !rc.hasCompute || !rc.now().Before(rc.computeExpiresAt) {
		return nil, false
	}
	return cloneResources(rc.compute), true
}

func (rc *ResourceCache) setCompute(resources []Resource) {
	if rc == nil {
		return
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.compute = cloneResources(resources)
	rc.computeExpiresAt = rc.now().Add(rc.ttl)
	rc.hasCompute = true
}

func (rc *ResourceCache) getFilesystem() ([]Resource, bool) {
	if rc == nil {
		return nil, false
	}
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	if !rc.hasFilesystem || !rc.now().Before(rc.filesystemExpiresAt) {
		return nil, false
	}
	return cloneResources(rc.filesystem), true
}

func (rc *ResourceCache) setFilesystem(resources []Resource) {
	if rc == nil {
		return
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.filesystem = cloneResources(resources)
	rc.filesystemExpiresAt = rc.now().Add(rc.ttl)
	rc.hasFilesystem = true
}

// Invalidate clears both compute and filesystem resource caches.
func (rc *ResourceCache) Invalidate() {
	if rc == nil {
		return
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.compute = nil
	rc.hasCompute = false
	rc.computeExpiresAt = time.Time{}
	rc.filesystem = nil
	rc.hasFilesystem = false
	rc.filesystemExpiresAt = time.Time{}
}

func cloneResources(in []Resource) []Resource {
	if in == nil {
		return nil
	}
	out := make([]Resource, len(in))
	copy(out, in)
	return out
}

// InvalidateResources clears cached compute and filesystem resources on the Service.
func (s *Service) InvalidateResources() {
	if s == nil || s.resources == nil {
		return
	}
	s.resources.Invalidate()
}

// InvalidateResources clears cached compute and filesystem resources shared by this Client.
func (c *Client) InvalidateResources() {
	if c == nil || c.service == nil {
		return
	}
	c.service.InvalidateResources()
}

// ComputeResources discovers IRI compute resources via GET /compute/resources,
// returning cached results if within TTL.
func (c *Client) ComputeResources(ctx context.Context) ([]Resource, error) {
	if c.service != nil {
		if cached, ok := c.service.resources.getCompute(); ok {
			return cached, nil
		}
	}
	resources, err := c.fetchComputeResources(ctx)
	if err != nil {
		return nil, err
	}
	if c.service != nil {
		c.service.resources.setCompute(resources)
	}
	return cloneResources(resources), nil
}

func (c *Client) fetchComputeResources(ctx context.Context) ([]Resource, error) {
	var resources []Resource
	if err := c.doJSON(ctx, requestSpec{
		method:      http.MethodGet,
		path:        "compute/resources",
		requireAuth: false,
		retryable:   true,
	}, &resources); err != nil {
		return nil, fmt.Errorf("discover compute resources: %w", err)
	}
	return resources, nil
}

// FilesystemResources discovers IRI filesystem resources via POST /filesystem/resources
// (falling back to GET /filesystem/resources on 405, 415, or 422), returning
// cached results if within TTL.
func (c *Client) FilesystemResources(ctx context.Context) ([]Resource, error) {
	if c.service != nil {
		if cached, ok := c.service.resources.getFilesystem(); ok {
			return cached, nil
		}
	}
	resources, err := c.fetchFilesystemResources(ctx)
	if err != nil {
		return nil, err
	}
	if c.service != nil {
		c.service.resources.setFilesystem(resources)
	}
	return cloneResources(resources), nil
}

func (c *Client) fetchFilesystemResources(ctx context.Context) ([]Resource, error) {
	var resources []Resource
	err := c.doJSON(ctx, requestSpec{
		method:      http.MethodPost,
		path:        "filesystem/resources",
		requireAuth: false,
		retryable:   true,
	}, &resources)
	if IsStatus(err, http.StatusMethodNotAllowed, http.StatusUnsupportedMediaType, http.StatusUnprocessableEntity) {
		err = c.doJSON(ctx, requestSpec{
			method:      http.MethodGet,
			path:        "filesystem/resources",
			requireAuth: false,
			retryable:   true,
		}, &resources)
	}
	if err != nil {
		return nil, fmt.Errorf("discover filesystem resources: %w", err)
	}
	return resources, nil
}

// NormalizeComputeSelector normalizes empty or legacy "perlmutter" selectors
// to the canonical NERSC IRI compute resource name "jobs".
func NormalizeComputeSelector(selector string) string {
	selector = strings.TrimSpace(selector)
	if selector == "" || strings.EqualFold(selector, "perlmutter") {
		return "jobs"
	}
	return selector
}

// NormalizeFilesystemSelector normalizes filesystem resource selectors. When
// selector is empty or "perlmutter", it infers the NERSC IRI filesystem resource
// from remotePath's mount prefix, defaulting to "scratch".
func NormalizeFilesystemSelector(selector, remotePath string) string {
	selector = strings.TrimSpace(selector)
	if selector != "" && !strings.EqualFold(selector, "perlmutter") {
		return selector
	}
	remotePath = strings.TrimSpace(remotePath)
	switch {
	case remotePath == "/pscratch" || strings.HasPrefix(remotePath, "/pscratch/"):
		return "scratch"
	case remotePath == "/global/cfs" || strings.HasPrefix(remotePath, "/global/cfs/"):
		return "cfs"
	case remotePath == "/global/common" || strings.HasPrefix(remotePath, "/global/common/"):
		return "common"
	case remotePath == "/global/homes" || strings.HasPrefix(remotePath, "/global/homes/"),
		remotePath == "/global/u1" || strings.HasPrefix(remotePath, "/global/u1/"),
		remotePath == "/global/u2" || strings.HasPrefix(remotePath, "/global/u2/"):
		return "homes"
	default:
		return "scratch"
	}
}

// ResolveComputeResource resolves a compute resource selector (UUID, name, or
// unique group, normalizing "" and "perlmutter" to "jobs") against discovered
// compute resources.
func (c *Client) ResolveComputeResource(ctx context.Context, selector string) (Resource, error) {
	normalized := NormalizeComputeSelector(selector)
	if c.service != nil {
		if cached, ok := c.service.resources.getCompute(); ok {
			if res, err := MatchResource(cached, normalized); err == nil {
				return res, nil
			}
			// Warm cache miss: invalidate and retry once against live discovery.
			c.InvalidateResources()
		}
	}
	resources, err := c.ComputeResources(ctx)
	if err != nil {
		return Resource{}, err
	}
	return MatchResource(resources, normalized)
}

// ResolveFilesystemResource resolves a filesystem resource selector against
// discovered filesystem resources, inferring the canonical NERSC resource from
// remotePath when selector is "" or "perlmutter".
func (c *Client) ResolveFilesystemResource(ctx context.Context, selector, remotePath string) (Resource, error) {
	normalized := NormalizeFilesystemSelector(selector, remotePath)
	if c.service != nil {
		if cached, ok := c.service.resources.getFilesystem(); ok {
			if res, err := MatchResource(cached, normalized); err == nil {
				return res, nil
			}
			c.InvalidateResources()
		}
	}
	resources, err := c.FilesystemResources(ctx)
	if err != nil {
		return Resource{}, err
	}
	return MatchResource(resources, normalized)
}

func (c *Client) withComputeResource(ctx context.Context, selector string, fn func(Resource) error) error {
	res, err := c.ResolveComputeResource(ctx, selector)
	if err != nil {
		return err
	}
	err = fn(res)
	if IsStatus(err, http.StatusNotFound) {
		c.InvalidateResources()
		if refreshed, refreshErr := c.ResolveComputeResource(ctx, selector); refreshErr == nil && refreshed.ID != res.ID {
			return fn(refreshed)
		}
	}
	return err
}

func (c *Client) withFilesystemResource(ctx context.Context, selector, remotePath string, fn func(Resource) error) error {
	res, err := c.ResolveFilesystemResource(ctx, selector, remotePath)
	if err != nil {
		return err
	}
	err = fn(res)
	if IsStatus(err, http.StatusNotFound) {
		c.InvalidateResources()
		if refreshed, refreshErr := c.ResolveFilesystemResource(ctx, selector, remotePath); refreshErr == nil && refreshed.ID != res.ID {
			return fn(refreshed)
		}
	}
	return err
}

// MatchResource performs strict 3-pass resource matching:
//  1. Exact r.ID == selector
//  2. Exact r.Name == selector
//  3. Exact r.Group == selector (only when Passes 1 and 2 find 0 matches, failing on >1 match)
func MatchResource(resources []Resource, selector string) (Resource, error) {
	selector = strings.TrimSpace(selector)
	if selector == "" {
		return Resource{}, fmt.Errorf("resource selector is required")
	}
	if len(resources) == 0 {
		return Resource{}, fmt.Errorf("resource %q not found: facility returned 0 resources", selector)
	}

	// Pass 1: exact ID match.
	var idMatches []Resource
	for _, r := range resources {
		if r.ID == selector {
			idMatches = append(idMatches, r)
		}
	}
	if len(idMatches) == 1 {
		return idMatches[0], nil
	}
	if len(idMatches) > 1 {
		return Resource{}, fmt.Errorf("ambiguous resource selector %q matched %d resources by id: [%s]",
			selector, len(idMatches), formatResourceSummaries(idMatches))
	}

	// Pass 2: exact Name match.
	var nameMatches []Resource
	for _, r := range resources {
		if r.Name == selector {
			nameMatches = append(nameMatches, r)
		}
	}
	if len(nameMatches) == 1 {
		return nameMatches[0], nil
	}
	if len(nameMatches) > 1 {
		return Resource{}, fmt.Errorf("ambiguous resource selector %q matched %d resources by name: [%s]",
			selector, len(nameMatches), formatResourceSummaries(nameMatches))
	}

	// Pass 3: exact Group match (only reached when Passes 1 & 2 found 0 matches).
	var groupMatches []Resource
	for _, r := range resources {
		if r.Group == selector {
			groupMatches = append(groupMatches, r)
		}
	}
	if len(groupMatches) == 1 {
		return groupMatches[0], nil
	}
	if len(groupMatches) > 1 {
		return Resource{}, fmt.Errorf("ambiguous resource selector %q matched %d resources by group: [%s]",
			selector, len(groupMatches), formatResourceSummaries(groupMatches))
	}

	return Resource{}, fmt.Errorf("resource %q not found (available: [%s])",
		selector, formatResourceSummaries(resources))
}

func formatResourceSummaries(resources []Resource) string {
	parts := make([]string, 0, len(resources))
	for _, r := range resources {
		parts = append(parts, fmt.Sprintf("id=%s name=%s group=%s", r.ID, r.Name, r.Group))
	}
	return strings.Join(parts, ", ")
}
