package provider

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"path"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"vk-provider-nersc/pkg/iri"
	"vk-provider-nersc/pkg/superfacility"
)

// BackendType identifies the NERSC facility API backend used for a Pod.
type BackendType string

const (
	// BackendIRI selects the NERSC IRI Facility API v2 backend.
	BackendIRI BackendType = "iri"

	// BackendSFAPI selects the legacy NERSC Superfacility API v1.2 backend.
	BackendSFAPI BackendType = "sfapi"

	// AnnotationBackend overrides the provider's default backend on a per-Pod basis ("iri" or "sfapi").
	AnnotationBackend = "nersc.vk/backend"

	// AnnotationIRIComputeResource selects the IRI compute resource name or UUID (defaults to "jobs").
	AnnotationIRIComputeResource = "nersc.iri/computeResource"

	// AnnotationIRIFilesystemResource selects the IRI filesystem resource name or UUID (defaults to path-inferred "scratch").
	AnnotationIRIFilesystemResource = "nersc.iri/filesystemResource"

	// DefaultSFAPIEndpoint is the default base URL for the legacy NERSC Superfacility API.
	DefaultSFAPIEndpoint = "https://api.nersc.gov/api/v1.2"

	defaultLogPollInterval = 5 * time.Second
)

// ProviderConfig configures a dual-backend NerscProvider.
type ProviderConfig struct {
	DefaultBackend         BackendType   // resolved from NERSC_API_BACKEND ("iri" or "sfapi")
	IRIEndpoint            string        // IRI_API_ENDPOINT (defaults to iri.DefaultEndpoint)
	SFEndpoint             string        // SF_API_ENDPOINT (defaults to DefaultSFAPIEndpoint when needed)
	NodeName               string        // VK_NODE_NAME (defaults to "perlmutter-vk")
	NodeAddress            string        // VK_NODE_IP / POD_IP (defaults to "127.0.0.1")
	IRITransferLocalRoot   string        // IRI_TRANSFER_LOCAL_ROOT
	SFAPITransferLocalRoot string        // SFAPI_TRANSFER_LOCAL_ROOT
	IRIScratchBase         string        // IRI_SCRATCH_BASE (optional concrete path override)
	TokenResolver          TokenResolver // required per-Pod token resolver
	GlobusClientResolver   GlobusClientResolver
	IRIServiceOptions      []iri.ServiceOption // optional options forwarded to iri.NewService
}

type iriClientFactory func(token string) iriJobClient

type iriJobClient interface {
	ComputeResources(ctx context.Context) ([]iri.Resource, error)
	ResolveScratchBase(ctx context.Context) (string, error)
	SubmitJob(ctx context.Context, resourceSelector string, spec iri.JobSpec, idempotencyKey string) (iri.Job, error)
	GetJobStatus(ctx context.Context, resourceSelector, jobID string) (iri.JobStatusInfo, error)
	CancelJob(ctx context.Context, resourceSelector, jobID string) error
	Mkdir(ctx context.Context, resourceSelector, remotePath string, parent bool) error
	UploadFile(ctx context.Context, resourceSelector, remotePath, filename string, contents io.Reader) error
	DownloadFile(ctx context.Context, resourceSelector, remotePath string) ([]byte, error)
	ViewFile(ctx context.Context, resourceSelector, remotePath string, offset, size int64) (string, error)
	TailFile(ctx context.Context, resourceSelector, remotePath string, lines *int64, bytesCount *int64) (string, error)
}

// ResolveDefaultBackend resolves the provider's default backend from NERSC_API_BACKEND,
// IRI_API_ENDPOINT, and SF_API_ENDPOINT.
func ResolveDefaultBackend(rawBackend, iriEndpoint, sfEndpoint string) (BackendType, error) {
	trimmed := strings.ToLower(strings.TrimSpace(rawBackend))
	if trimmed != "" {
		switch BackendType(trimmed) {
		case BackendIRI:
			return BackendIRI, nil
		case BackendSFAPI:
			return BackendSFAPI, nil
		default:
			return "", fmt.Errorf("invalid NERSC_API_BACKEND %q: must be %q or %q", rawBackend, BackendIRI, BackendSFAPI)
		}
	}

	if strings.TrimSpace(iriEndpoint) != "" {
		return BackendIRI, nil
	}
	if strings.TrimSpace(sfEndpoint) != "" {
		return BackendSFAPI, nil
	}
	return BackendIRI, nil
}

// NewNerscProviderWithConfig creates a NerscProvider supporting both the IRI v2
// and Superfacility v1.2 backends at runtime.
func NewNerscProviderWithConfig(cfg ProviderConfig) (*NerscProvider, error) {
	defaultBackend, err := ResolveDefaultBackend(string(cfg.DefaultBackend), cfg.IRIEndpoint, cfg.SFEndpoint)
	if err != nil {
		return nil, err
	}
	if cfg.TokenResolver == nil {
		return nil, fmt.Errorf("token resolver is required")
	}

	iriEndpoint := strings.TrimSpace(cfg.IRIEndpoint)
	if iriEndpoint == "" {
		iriEndpoint = iri.DefaultEndpoint
	}
	iriSvc, err := iri.NewService(iriEndpoint, cfg.IRIServiceOptions...)
	if err != nil {
		return nil, fmt.Errorf("invalid IRI_API_ENDPOINT: %w", err)
	}

	sfEndpoint := strings.TrimSpace(cfg.SFEndpoint)
	if sfEndpoint == "" {
		sfEndpoint = DefaultSFAPIEndpoint
	}
	validatedSFEndpoint, err := validateAPIEndpoint(sfEndpoint, "SF_API_ENDPOINT")
	if err != nil {
		return nil, err
	}

	iriScratchBase := strings.TrimSpace(cfg.IRIScratchBase)
	if iriScratchBase != "" {
		if !path.IsAbs(iriScratchBase) || strings.Contains(iriScratchBase, "$") {
			return nil, fmt.Errorf("invalid IRI_SCRATCH_BASE %q: must be a concrete absolute path without shell variables", cfg.IRIScratchBase)
		}
		iriScratchBase = path.Clean(iriScratchBase)
	}

	nodeName := strings.TrimSpace(cfg.NodeName)
	if nodeName == "" {
		nodeName = "perlmutter-vk"
	}
	nodeAddress := strings.TrimSpace(cfg.NodeAddress)
	if nodeAddress == "" {
		nodeAddress = "127.0.0.1"
	}

	return &NerscProvider{
		defaultBackend:       defaultBackend,
		iriEndpoint:          iriSvc.Endpoint(),
		sfEndpoint:           validatedSFEndpoint,
		iriService:           iriSvc,
		iriClientFactory:     func(token string) iriJobClient { return iriSvc.Client(token) },
		sfClientFactory:      func(token string) jobClient { return superfacility.New(validatedSFEndpoint, token) },
		tokenResolver:        cfg.TokenResolver,
		globusClientResolver: cfg.GlobusClientResolver,
		nodeName:             nodeName,
		nodeAddress:          nodeAddress,
		iriTransferLocalRoot: strings.TrimSpace(cfg.IRITransferLocalRoot),
		localTransferRoot:    strings.TrimSpace(cfg.SFAPITransferLocalRoot),
		iriScratchBase:       iriScratchBase,
		transferPollInterval: defaultTransferPollInterval,
		transferTimeout:      defaultTransferTimeout,
		logPollInterval:      defaultLogPollInterval,
		podMap:               make(map[string]podJobState),
		stagingMap:           make(map[string]*podStagingState),
	}, nil
}

func validateAPIEndpoint(endpoint, envName string) (string, error) {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return "", fmt.Errorf("%s is required", envName)
	}
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("invalid %s: %w", envName, err)
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("invalid %s: must include scheme and host", envName)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("invalid %s: scheme must be http or https", envName)
	}
	return strings.TrimRight(endpoint, "/"), nil
}

// DefaultBackend returns the provider's configured default backend.
func (p *NerscProvider) DefaultBackend() BackendType {
	return p.effectiveDefaultBackend()
}

// IRIService returns the shared *iri.Service used by the provider.
func (p *NerscProvider) IRIService() *iri.Service {
	return p.iriService
}

// SetIRIService overrides the shared *iri.Service and binds iriClientFactory to it.
func (p *NerscProvider) SetIRIService(svc *iri.Service) {
	if svc == nil {
		return
	}
	p.iriService = svc
	p.iriEndpoint = svc.Endpoint()
	p.iriClientFactory = func(token string) iriJobClient { return svc.Client(token) }
}

// SetIRITransferLocalRoot sets the provider-local directory root for IRI inline staging.
func (p *NerscProvider) SetIRITransferLocalRoot(root string) {
	root = strings.TrimSpace(root)
	if root != "" {
		p.iriTransferLocalRoot = root
	}
}

// SetIRIScratchBase sets the concrete Perlmutter scratch base override for IRI jobs.
func (p *NerscProvider) SetIRIScratchBase(scratchBase string) {
	scratchBase = strings.TrimSpace(scratchBase)
	if scratchBase != "" {
		p.iriScratchBase = path.Clean(scratchBase)
	}
}

// SetLogPollInterval overrides the poll interval used when streaming pod logs.
func (p *NerscProvider) SetLogPollInterval(interval time.Duration) {
	if interval > 0 {
		p.logPollInterval = interval
	}
}

func (p *NerscProvider) effectiveDefaultBackend() BackendType {
	if p.defaultBackend != "" {
		return p.defaultBackend
	}
	if (p.iriClientFactory != nil || p.iriService != nil) && p.sfClientFactory == nil {
		return BackendIRI
	}
	return BackendSFAPI
}

func (p *NerscProvider) backendForPod(pod *corev1.Pod) (BackendType, error) {
	raw := getAnnotation(pod, AnnotationBackend)
	if raw == "" {
		return p.effectiveDefaultBackend(), nil
	}
	switch BackendType(strings.ToLower(strings.TrimSpace(raw))) {
	case BackendIRI:
		return BackendIRI, nil
	case BackendSFAPI:
		return BackendSFAPI, nil
	default:
		return "", fmt.Errorf("%s must be %q or %q, got %q", AnnotationBackend, BackendIRI, BackendSFAPI, raw)
	}
}

func (p *NerscProvider) effectiveStateBackend(state podJobState) BackendType {
	if state.backend != "" {
		return state.backend
	}
	if b, err := p.backendForPod(state.pod); err == nil && b != "" {
		return b
	}
	return p.effectiveDefaultBackend()
}

func (p *NerscProvider) effectiveLogPollInterval() time.Duration {
	if p.logPollInterval > 0 {
		return p.logPollInterval
	}
	return defaultLogPollInterval
}
