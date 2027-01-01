package provider

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	globusapi "vk-provider-nersc/pkg/globus"
	"vk-provider-nersc/pkg/iri"
	"vk-provider-nersc/pkg/scripts"
	"vk-provider-nersc/pkg/superfacility"
)

type NerscProvider struct {
	defaultBackend       BackendType
	iriEndpoint          string
	sfEndpoint           string
	iriService           *iri.Service
	iriClientFactory     iriClientFactory
	sfClientFactory      jobClientFactory
	tokenResolver        TokenResolver
	globusClientResolver GlobusClientResolver
	nodeName             string
	nodeAddress          string
	iriTransferLocalRoot string
	localTransferRoot    string
	iriScratchBase       string
	transferPollInterval time.Duration
	transferTimeout      time.Duration
	logPollInterval      time.Duration
	mu                   sync.RWMutex
	podMap               map[string]podJobState // podKey -> job state
	stagingMap           map[string]*podStagingState
}

type jobClientFactory func(token string) jobClient

type jobClient interface {
	SubmitJob(context.Context, superfacility.JobSubmissionRequest) (string, error)
	GetJobStatus(context.Context, string) (string, error)
	CancelJob(context.Context, string) error
	FetchJobLogs(context.Context, string) (string, error)
	UploadFile(context.Context, string, string, string, io.Reader) error
	RunCommand(context.Context, string, string) (string, error)
	DownloadFile(context.Context, string, string) ([]byte, error)
}

type TokenResolver interface {
	TokenForPod(context.Context, *corev1.Pod) (string, error)
}

const (
	defaultTransferPollInterval = 15 * time.Second
	defaultTransferTimeout      = 30 * time.Minute
	maxIRIOneShotLogBytes       = 32 * 1024 * 1024

	perlmutterMachine = "perlmutter"

	annotationTokenSecretName = "nersc.sf/tokenSecretName"
	annotationTokenSecretKey  = "nersc.sf/tokenSecretKey"
	annotationSlurmAccount    = "nersc.slurm/account"
	annotationInputSource     = "nersc.sf/inputSource"
	annotationOutputDest      = "nersc.sf/outputDest"
	annotationStageOut        = "nersc.sf/stageOut"
	annotationTransferMode    = "nersc.sf/transferMode"
	annotationScratchBase     = "nersc.sf/scratchBase"
	annotationStageVolume     = "nersc.sf/stageVolume"
	annotationInputVolume     = "nersc.sf/inputVolume"
	annotationOutputVolume    = "nersc.sf/outputVolume"
)

type podJobState struct {
	backend            BackendType
	jobID              string
	pod                *corev1.Pod
	computeResource    string
	filesystemResource string
	stdoutPath         string
	lastStatus         *iri.JobStatusInfo
}

type podStagingState struct {
	transferMode     stagingTransferMode
	inputTransferID  string
	inputSource      *globusLocation
	inputLocalPath   string
	inputTargetDir   string
	inputTargetPath  string
	outputTransferID string
	outputStatus     transferStatus
	outputError      string
	outputRequest    *globusapi.TransferRequest
	outputDest       *globusLocation
	outputLocalPath  string
	outputSourceDir  string
	outputSourcePath string
}

type stagingTransferMode string

const (
	stagingTransferModeGlobus stagingTransferMode = "globus"
	stagingTransferModeIRI    stagingTransferMode = "iri"
	stagingTransferModeSFAPI  stagingTransferMode = "sfapi"
)

type transferStatus string

const (
	transferNotStarted transferStatus = ""
	transferStarting   transferStatus = "starting"
	transferRunning    transferStatus = "running"
	transferSucceeded  transferStatus = "succeeded"
	transferFailed     transferStatus = "failed"
)

type globusLocation struct {
	Endpoint string
	Path     string
}

func NewNerscProvider(endpoint, nodeName string, tokenResolver TokenResolver) (*NerscProvider, error) {
	endpoint = strings.TrimSpace(endpoint)
	nodeName = strings.TrimSpace(nodeName)
	if endpoint == "" {
		return nil, fmt.Errorf("SF_API_ENDPOINT is required")
	}
	endpointURL, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("invalid SF_API_ENDPOINT: %w", err)
	}
	if endpointURL.Scheme == "" || endpointURL.Host == "" {
		return nil, fmt.Errorf("invalid SF_API_ENDPOINT: must include scheme and host")
	}
	if tokenResolver == nil {
		return nil, fmt.Errorf("Superfacility token resolver is required")
	}
	if nodeName == "" {
		nodeName = "perlmutter-vk"
	}

	iriSvc, err := iri.NewService(iri.DefaultEndpoint)
	if err != nil {
		return nil, fmt.Errorf("initialize default IRI service: %w", err)
	}

	return &NerscProvider{
		defaultBackend:       BackendSFAPI,
		iriEndpoint:          iriSvc.Endpoint(),
		sfEndpoint:           strings.TrimRight(endpoint, "/"),
		iriService:           iriSvc,
		iriClientFactory:     func(token string) iriJobClient { return iriSvc.Client(token) },
		sfClientFactory:      func(token string) jobClient { return superfacility.New(endpoint, token) },
		tokenResolver:        tokenResolver,
		nodeName:             nodeName,
		nodeAddress:          "127.0.0.1",
		transferPollInterval: defaultTransferPollInterval,
		transferTimeout:      defaultTransferTimeout,
		logPollInterval:      defaultLogPollInterval,
		podMap:               make(map[string]podJobState),
		stagingMap:           make(map[string]*podStagingState),
	}, nil
}

func (p *NerscProvider) SetNodeAddress(address string) {
	address = strings.TrimSpace(address)
	if address != "" {
		p.nodeAddress = address
	}
}

func (p *NerscProvider) SetLocalTransferRoot(root string) {
	root = strings.TrimSpace(root)
	if root != "" {
		p.localTransferRoot = root
	}
}

func (p *NerscProvider) SetGlobusClientResolver(resolver GlobusClientResolver) {
	p.globusClientResolver = resolver
}

func VirtualNodeLabels(nodeName string) map[string]string {
	return map[string]string{
		"type":                   "virtual-kubelet",
		"kubernetes.io/role":     "agent",
		"kubernetes.io/hostname": nodeName,
		"kubernetes.io/os":       "linux",
		"kubernetes.io/arch":     "amd64",
	}
}

func (p *NerscProvider) CreatePod(ctx context.Context, pod *corev1.Pod) error {
	if pod == nil {
		return fmt.Errorf("pod is required")
	}
	if len(pod.Spec.Containers) == 0 {
		return fmt.Errorf("pod %s has no containers", podKey(pod))
	}

	key := podKey(pod)
	if jobID, exists := p.jobIDForPodKey(key); exists {
		log.Printf("Pod %s is already tracked as job %s", key, jobID)
		return nil
	}

	backend, err := p.backendForPod(pod)
	if err != nil {
		return err
	}
	if backend == BackendIRI {
		return p.createPodIRI(ctx, key, pod)
	}
	return p.createPodSFAPI(ctx, key, pod)
}

func (p *NerscProvider) createPodSFAPI(ctx context.Context, key string, pod *corev1.Pod) error {
	token, err := p.tokenForPodBackend(ctx, pod, BackendSFAPI)
	if err != nil {
		return fmt.Errorf("resolve Superfacility token for pod %s: %w", key, err)
	}
	client, err := p.clientForToken(token)
	if err != nil {
		return fmt.Errorf("create Superfacility client for pod %s: %w", key, err)
	}

	ssName, ordinal := detectStatefulSet(pod)

	scratchRoot, _ := getBackendAnnotation(pod, BackendSFAPI, annotationIRIScratchBase, annotationScratchBase)
	if scratchRoot == "" {
		scratchRoot = "$SCRATCH/vk-provider-nersc"
	}

	jobScratchBase := computeJobScratchBase(scratchRoot, pod.Name, ssName, ordinal)
	volumeScratchPaths := buildVolumeScratchPaths(pod.Spec.Volumes, jobScratchBase)

	staging, err := buildStagingStateForBackend(pod, BackendSFAPI, jobScratchBase, volumeScratchPaths)
	if err != nil {
		return err
	}
	if staging != nil {
		if err := p.stageInputSFAPI(ctx, client, key, staging, pod); err != nil {
			return err
		}
	}

	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	if pod.Annotations["nersc.slurm/output"] == "" {
		pod.Annotations["nersc.slurm/output"] = pod.Name + ".out"
	}
	if pod.Annotations["nersc.slurm/workdir"] == "" && path.IsAbs(jobScratchBase) && !strings.Contains(jobScratchBase, "$") {
		// Slurm applies --chdir before the batch script runs, so the in-script
		// volume setup cannot create this directory first. Stage-in may have
		// created it already, but pods without staging have nothing else that
		// would, and the job would fail before executing.
		if err := p.createRemoteDir(ctx, client, jobScratchBase); err != nil {
			return fmt.Errorf("create job scratch directory %s for pod %s: %w", jobScratchBase, key, err)
		}
		pod.Annotations["nersc.slurm/workdir"] = jobScratchBase
	}

	var script string
	if len(pod.Spec.Containers) > 1 {
		script, err = scripts.PodToSlurmPodmanMultiWithVolumes(pod, volumeScratchPaths)
	} else {
		script, err = scripts.PodToSlurmPodmanWithVolumes(pod, volumeScratchPaths)
	}
	if err != nil {
		return fmt.Errorf("generate slurm script for pod %s: %w", key, err)
	}

	jobID, err := client.SubmitJob(ctx, superfacility.JobSubmissionRequest{
		Script:  script,
		System:  "perlmutter",
		Project: projectFromSlurmAccount(pod),
	})
	if err != nil {
		return err
	}

	p.mu.Lock()
	if existing, exists := p.podMap[key]; exists {
		p.mu.Unlock()
		if cancelErr := client.CancelJob(ctx, jobID); cancelErr != nil {
			return fmt.Errorf("pod %s was concurrently submitted as job %s; failed to cancel duplicate job %s: %w", key, existing.jobID, jobID, cancelErr)
		}
		log.Printf("Pod %s was concurrently submitted as job %s; cancelled duplicate job %s", key, existing.jobID, jobID)
		return nil
	}
	p.podMap[key] = podJobState{
		backend: BackendSFAPI,
		jobID:   jobID,
		pod:     pod.DeepCopy(),
	}
	if p.stagingMap == nil {
		p.stagingMap = make(map[string]*podStagingState)
	}
	if staging != nil {
		p.stagingMap[key] = staging
	}
	p.mu.Unlock()

	log.Printf("Pod %s submitted via SFAPI as job %s (StatefulSet: %s, Ordinal: %d)", key, jobID, ssName, ordinal)
	return nil
}

func (p *NerscProvider) createPodIRI(ctx context.Context, key string, pod *corev1.Pod) error {
	token, err := p.tokenForPodBackend(ctx, pod, BackendIRI)
	if err != nil {
		return fmt.Errorf("resolve IRI token for pod %s: %w", key, err)
	}
	iriClient, err := p.iriClientForToken(token)
	if err != nil {
		return fmt.Errorf("create IRI client for pod %s: %w", key, err)
	}

	ssName, ordinal := detectStatefulSet(pod)
	scratchRoot, err := p.resolveIRIScratchRoot(ctx, iriClient, pod)
	if err != nil {
		return fmt.Errorf("resolve IRI scratch path for pod %s: %w", key, err)
	}

	jobScratchBase := computeJobScratchBase(scratchRoot, pod.Name, ssName, ordinal)
	if !path.IsAbs(jobScratchBase) || strings.Contains(jobScratchBase, "$") {
		return fmt.Errorf("IRI backend requires concrete absolute scratch path without shell variables, got %q", jobScratchBase)
	}
	volumeScratchPaths := buildVolumeScratchPaths(pod.Spec.Volumes, jobScratchBase)

	fsSelector := getAnnotation(pod, AnnotationIRIFilesystemResource)
	computeSelector := iri.NormalizeComputeSelector(getAnnotation(pod, AnnotationIRIComputeResource))

	staging, err := buildStagingStateForBackend(pod, BackendIRI, jobScratchBase, volumeScratchPaths)
	if err != nil {
		return err
	}
	if staging != nil {
		if err := p.stageInputIRI(ctx, iriClient, fsSelector, key, staging, pod); err != nil {
			return err
		}
	}

	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	if pod.Annotations["nersc.slurm/output"] == "" {
		pod.Annotations["nersc.slurm/output"] = pod.Name + ".out"
	}
	if pod.Annotations["nersc.slurm/workdir"] == "" {
		if err := iriClient.Mkdir(ctx, fsSelector, jobScratchBase, true); err != nil {
			return fmt.Errorf("create job scratch directory %s for pod %s: %w", jobScratchBase, key, err)
		}
		pod.Annotations["nersc.slurm/workdir"] = jobScratchBase
	}

	spec, err := scripts.PodToIRIJobSpec(pod, volumeScratchPaths)
	if err != nil {
		return fmt.Errorf("generate IRI job spec for pod %s: %w", key, err)
	}

	idempotencyKey := strings.TrimSpace(string(pod.UID))
	if idempotencyKey == "" {
		idempotencyKey = "vk-nersc:" + key
	}

	job, err := iriClient.SubmitJob(ctx, computeSelector, spec, idempotencyKey)
	if err != nil {
		return err
	}

	stdoutPath := firstNonEmpty(spec.StdoutPath, scripts.OutputPathForPod(pod))
	if job.JobSpec != nil && strings.TrimSpace(job.JobSpec.StdoutPath) != "" {
		stdoutPath = strings.TrimSpace(job.JobSpec.StdoutPath)
	}

	p.mu.Lock()
	if existing, exists := p.podMap[key]; exists {
		p.mu.Unlock()
		if cancelErr := iriClient.CancelJob(ctx, computeSelector, job.ID); cancelErr != nil {
			return fmt.Errorf("pod %s was concurrently submitted as job %s; failed to cancel duplicate job %s: %w", key, existing.jobID, job.ID, cancelErr)
		}
		log.Printf("Pod %s was concurrently submitted as job %s; cancelled duplicate job %s", key, existing.jobID, job.ID)
		return nil
	}
	p.podMap[key] = podJobState{
		backend:            BackendIRI,
		jobID:              job.ID,
		pod:                pod.DeepCopy(),
		computeResource:    computeSelector,
		filesystemResource: fsSelector,
		stdoutPath:         stdoutPath,
	}
	if p.stagingMap == nil {
		p.stagingMap = make(map[string]*podStagingState)
	}
	if staging != nil {
		p.stagingMap[key] = staging
	}
	p.mu.Unlock()

	log.Printf("Pod %s submitted via IRI as job %s (StatefulSet: %s, Ordinal: %d)", key, job.ID, ssName, ordinal)
	return nil
}

func (p *NerscProvider) resolveIRIScratchRoot(ctx context.Context, iriClient iriJobClient, pod *corev1.Pod) (string, error) {
	rawScratch, _ := getBackendAnnotation(pod, BackendIRI, annotationIRIScratchBase, annotationScratchBase)
	if rawScratch == "" {
		if p.iriScratchBase != "" {
			return p.iriScratchBase, nil
		}
		return iriClient.ResolveScratchBase(ctx)
	}

	if suffix, ok := parseScratchVarSuffix(rawScratch); ok {
		var userScratch string
		if p.iriScratchBase != "" {
			userScratch = strings.TrimSuffix(p.iriScratchBase, "/vk-provider-nersc")
		} else {
			defaultBase, err := iriClient.ResolveScratchBase(ctx)
			if err != nil {
				return "", err
			}
			userScratch = strings.TrimSuffix(defaultBase, "/vk-provider-nersc")
		}
		if suffix == "" {
			return path.Clean(userScratch), nil
		}
		return path.Join(userScratch, suffix), nil
	}

	return rawScratch, nil
}

func parseScratchVarSuffix(raw string) (string, bool) {
	switch {
	case raw == "$SCRATCH" || raw == "${SCRATCH}":
		return "", true
	case strings.HasPrefix(raw, "$SCRATCH/"):
		return raw[len("$SCRATCH"):], true
	case strings.HasPrefix(raw, "${SCRATCH}/"):
		return raw[len("${SCRATCH}"):], true
	default:
		return "", false
	}
}

func computeJobScratchBase(scratchRoot, podName, ssName string, ordinal int) string {
	if ssName != "" {
		return path.Join(scratchRoot, ssName, strconv.Itoa(ordinal))
	}
	return path.Join(scratchRoot, podName)
}

func buildVolumeScratchPaths(volumes []corev1.Volume, jobScratchBase string) map[string]string {
	volumeScratchPaths := make(map[string]string, len(volumes))
	for _, vol := range volumes {
		volumeScratchPaths[vol.Name] = path.Join(jobScratchBase, vol.Name)
	}
	return volumeScratchPaths
}

func (p *NerscProvider) UpdatePod(ctx context.Context, pod *corev1.Pod) error {
	// Pods are immutable in HPC context, so this is a no-op
	return nil
}

func (p *NerscProvider) DeletePod(ctx context.Context, pod *corev1.Pod) error {
	if pod == nil {
		return fmt.Errorf("pod is required")
	}

	key := podKey(pod)
	if state, exists := p.jobStateForPodKey(key); exists {
		backend := p.effectiveStateBackend(state)
		if backend == BackendIRI {
			iriClient, _, err := p.iriClientForPodState(ctx, key, state)
			if err != nil {
				return fmt.Errorf("create IRI client for pod %s: %w", key, err)
			}
			computeSelector := iri.NormalizeComputeSelector(state.computeResource)
			if err := iriClient.CancelJob(ctx, computeSelector, state.jobID); err != nil {
				log.Printf("Failed to cancel IRI job %s for pod %s: %v", state.jobID, key, err)
				return err
			}
		} else {
			client, _, err := p.clientForPodState(ctx, key, state)
			if err != nil {
				return fmt.Errorf("create Superfacility client for pod %s: %w", key, err)
			}
			if err := client.CancelJob(ctx, state.jobID); err != nil {
				log.Printf("Failed to cancel job %s for pod %s: %v", state.jobID, key, err)
				return err
			}
		}

		p.mu.Lock()
		if p.podMap[key].jobID == state.jobID {
			delete(p.podMap, key)
			delete(p.stagingMap, key)
		}
		p.mu.Unlock()

		log.Printf("Cancelled job %s for pod %s", state.jobID, key)
	} else {
		p.mu.Lock()
		delete(p.stagingMap, key)
		p.mu.Unlock()
	}
	return nil
}

func (p *NerscProvider) tokenForPodBackend(ctx context.Context, pod *corev1.Pod, backend BackendType) (string, error) {
	if p.tokenResolver == nil {
		return "", fmt.Errorf("token resolver is not configured")
	}
	var (
		token string
		err   error
	)
	if btr, ok := p.tokenResolver.(BackendTokenResolver); ok {
		token, err = btr.TokenForPodBackend(ctx, pod, backend)
	} else {
		token, err = p.tokenResolver.TokenForPod(ctx, pod)
	}
	if err != nil {
		return "", err
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return "", fmt.Errorf("resolved bearer token is empty")
	}
	return token, nil
}

func (p *NerscProvider) clientForToken(token string) (jobClient, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, fmt.Errorf("Superfacility token is empty")
	}
	if p.sfClientFactory == nil {
		return nil, fmt.Errorf("Superfacility client factory is not configured")
	}
	return p.sfClientFactory(token), nil
}

func (p *NerscProvider) iriClientForToken(token string) (iriJobClient, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, fmt.Errorf("IRI bearer token is empty")
	}
	if p.iriClientFactory != nil {
		return p.iriClientFactory(token), nil
	}
	if p.iriService != nil {
		return p.iriService.Client(token), nil
	}
	return nil, fmt.Errorf("IRI client factory is not configured")
}

func (p *NerscProvider) clientForPodState(ctx context.Context, key string, state podJobState) (jobClient, string, error) {
	if state.pod == nil {
		return nil, "", fmt.Errorf("pod %s missing stored credential reference", key)
	}
	token, err := p.tokenForPodBackend(ctx, state.pod, BackendSFAPI)
	if err != nil {
		return nil, "", err
	}
	client, err := p.clientForToken(token)
	if err != nil {
		return nil, "", err
	}
	return client, token, nil
}

func (p *NerscProvider) iriClientForPodState(ctx context.Context, key string, state podJobState) (iriJobClient, string, error) {
	if state.pod == nil {
		return nil, "", fmt.Errorf("pod %s missing stored credential reference", key)
	}
	token, err := p.tokenForPodBackend(ctx, state.pod, BackendIRI)
	if err != nil {
		return nil, "", err
	}
	client, err := p.iriClientForToken(token)
	if err != nil {
		return nil, "", err
	}
	return client, token, nil
}

func (p *NerscProvider) jobIDForPodKey(key string) (string, bool) {
	state, exists := p.jobStateForPodKey(key)
	return state.jobID, exists
}

func (p *NerscProvider) jobStateForPodKey(key string) (podJobState, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	state, exists := p.podMap[key]
	return state, exists
}

func (p *NerscProvider) recordIRIJobStatus(key, jobID string, info iri.JobStatusInfo) {
	p.mu.Lock()
	defer p.mu.Unlock()
	current, exists := p.podMap[key]
	if !exists || current.jobID != jobID {
		return
	}
	infoCopy := info
	if info.ExitCode != nil {
		code := *info.ExitCode
		infoCopy.ExitCode = &code
	}
	current.lastStatus = &infoCopy
	if current.stdoutPath == "" && strings.TrimSpace(info.StdoutPath) != "" {
		current.stdoutPath = strings.TrimSpace(info.StdoutPath)
	}
	p.podMap[key] = current
}

func (p *NerscProvider) podJobsSnapshot() map[string]podJobState {
	p.mu.RLock()
	defer p.mu.RUnlock()

	snapshot := make(map[string]podJobState, len(p.podMap))
	for key, state := range p.podMap {
		snapshot[key] = state
	}
	return snapshot
}

func (p *NerscProvider) stagingForPodKey(key string) *podStagingState {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.stagingMap[key]
}

func (p *NerscProvider) GetPod(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	key := fmt.Sprintf("%s/%s", namespace, name)
	state, exists := p.jobStateForPodKey(key)
	if !exists {
		return nil, fmt.Errorf("pod %s not found", key)
	}
	return p.fetchPodFromState(ctx, namespace, name, key, state)
}

func (p *NerscProvider) fetchPodFromState(ctx context.Context, namespace, name, key string, state podJobState) (*corev1.Pod, error) {
	backend := p.effectiveStateBackend(state)
	if backend == BackendIRI {
		iriClient, token, err := p.iriClientForPodState(ctx, key, state)
		if err != nil {
			return nil, fmt.Errorf("create IRI client for pod %s: %w", key, err)
		}
		computeSelector := iri.NormalizeComputeSelector(state.computeResource)
		info, err := iriClient.GetJobStatus(ctx, computeSelector, state.jobID)
		if err != nil {
			log.Printf("Failed to get IRI status for pod %s job %s: %v", key, state.jobID, err)
			return nil, err
		}
		p.recordIRIJobStatus(key, state.jobID, info)
		log.Printf("Pod %s IRI job %s status %q (raw=%q)", key, state.jobID, info.State, info.RawState)

		pod := state.pod.DeepCopy()
		pod.Name = name
		pod.Namespace = namespace
		pod.Status = p.podStatusForJob(ctx, key, token, mapJobStatusToPodPhase(info.State), pod, info.ExitCode, info.Message)
		return pod, nil
	}

	client, token, err := p.clientForPodState(ctx, key, state)
	if err != nil {
		return nil, fmt.Errorf("create Superfacility client for pod %s: %w", key, err)
	}

	status, err := client.GetJobStatus(ctx, state.jobID)
	if err != nil {
		log.Printf("Failed to get status for pod %s job %s: %v", key, state.jobID, err)
		return nil, err
	}
	log.Printf("Pod %s job %s status %q", key, state.jobID, status)

	pod := state.pod.DeepCopy()
	pod.Name = name
	pod.Namespace = namespace
	pod.Status = p.podStatusForJob(ctx, key, token, mapJobStatusToPodPhase(status), pod, nil, "")
	return pod, nil
}

func (p *NerscProvider) GetPodStatus(ctx context.Context, namespace, name string) (*corev1.PodStatus, error) {
	pod, err := p.GetPod(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	return &pod.Status, nil
}

func (p *NerscProvider) GetPods(ctx context.Context) ([]*corev1.Pod, error) {
	var pods []*corev1.Pod
	podJobs := p.podJobsSnapshot()
	keys := make([]string, 0, len(podJobs))
	for key := range podJobs {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	for _, key := range keys {
		state := podJobs[key]
		parts := strings.Split(key, "/")
		if len(parts) != 2 {
			continue
		}
		namespace, name := parts[0], parts[1]

		pod, err := p.fetchPodFromState(ctx, namespace, name, key, state)
		if err != nil {
			log.Printf("Failed to fetch status for pod %s (job %s): %v", key, state.jobID, err)
			continue
		}
		pods = append(pods, pod)
	}
	return pods, nil
}

func (p *NerscProvider) podStatusForJob(
	ctx context.Context,
	key, token string,
	jobPhase corev1.PodPhase,
	pod *corev1.Pod,
	exitCode *int,
	jobMessage string,
) corev1.PodStatus {
	status := corev1.PodStatus{
		Phase:   jobPhase,
		Message: strings.TrimSpace(jobMessage),
	}
	if jobPhase == corev1.PodSucceeded {
		staging := p.stagingForPodKey(key)
		if staging != nil && staging.hasStageOut() {
			status = p.reconcileStageOut(ctx, key, token)
		}
	}

	return statusWithContainerStatesWithExitCode(status, pod, exitCode)
}

func statusWithContainerStates(status corev1.PodStatus, pod *corev1.Pod) corev1.PodStatus {
	return statusWithContainerStatesWithExitCode(status, pod, nil)
}

func statusWithContainerStatesWithExitCode(status corev1.PodStatus, pod *corev1.Pod, exitCode *int) corev1.PodStatus {
	if pod == nil || len(pod.Spec.Containers) == 0 {
		return status
	}

	now := metav1.Now()
	containerStatuses := make([]corev1.ContainerStatus, 0, len(pod.Spec.Containers))
	for _, container := range pod.Spec.Containers {
		containerStatus := corev1.ContainerStatus{
			Name:         container.Name,
			Image:        container.Image,
			RestartCount: 0,
		}

		switch status.Phase {
		case corev1.PodPending:
			containerStatus.State.Waiting = &corev1.ContainerStateWaiting{
				Reason:  firstNonEmptyStatus(status.Reason, "Pending"),
				Message: status.Message,
			}
		case corev1.PodRunning:
			containerStatus.Ready = true
			containerStatus.State.Running = &corev1.ContainerStateRunning{
				StartedAt: now,
			}
		case corev1.PodSucceeded:
			code := int32(0)
			if exitCode != nil {
				code = int32(*exitCode)
			}
			containerStatus.State.Terminated = &corev1.ContainerStateTerminated{
				ExitCode:   code,
				Reason:     firstNonEmptyStatus(status.Reason, "Completed"),
				Message:    status.Message,
				StartedAt:  now,
				FinishedAt: now,
			}
		case corev1.PodFailed:
			code := int32(1)
			if exitCode != nil && *exitCode != 0 {
				code = int32(*exitCode)
			}
			containerStatus.State.Terminated = &corev1.ContainerStateTerminated{
				ExitCode:   code,
				Reason:     firstNonEmptyStatus(status.Reason, "Error"),
				Message:    status.Message,
				StartedAt:  now,
				FinishedAt: now,
			}
		}
		containerStatuses = append(containerStatuses, containerStatus)
	}
	status.ContainerStatuses = containerStatuses
	return status
}

func firstNonEmptyStatus(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func (p *NerscProvider) GetPodLogs(ctx context.Context, namespace, name, container string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
	key := fmt.Sprintf("%s/%s", namespace, name)
	state, exists := p.jobStateForPodKey(key)
	if !exists {
		return nil, fmt.Errorf("pod %s not found", key)
	}

	if p.effectiveStateBackend(state) == BackendIRI {
		iriClient, _, err := p.iriClientForPodState(ctx, key, state)
		if err != nil {
			return nil, fmt.Errorf("create IRI client for pod %s: %w", key, err)
		}
		if opts != nil && opts.Follow {
			return p.followIRIPodLogs(ctx, iriClient, state, opts), nil
		}
		return p.getIRIPodLogs(ctx, iriClient, state, opts)
	}

	client, _, err := p.clientForPodState(ctx, key, state)
	if err != nil {
		return nil, fmt.Errorf("create Superfacility client for pod %s: %w", key, err)
	}
	if opts != nil && opts.Follow {
		return p.followSFAPIPodLogs(ctx, client, key, state, opts), nil
	}

	data, err := fetchSFAPIPodLogs(ctx, client, key, state)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(applyPodLogOptions(data, opts))), nil
}

func fetchSFAPIPodLogs(ctx context.Context, client jobClient, key string, state podJobState) ([]byte, error) {
	logs, err := client.FetchJobLogs(ctx, state.jobID)
	if err == nil {
		return []byte(logs), nil
	}

	log.Printf("Failed to fetch logs for pod %s job %s via SFAPI status API: %v", key, state.jobID, err)
	outputPath := scripts.OutputPathForPod(state.pod)
	if outputPath == "" {
		return nil, err
	}
	log.Printf("Attempting to fetch logs from output file %s", outputPath)
	data, downloadErr := client.DownloadFile(ctx, "dtns", outputPath)
	if downloadErr != nil {
		log.Printf("Failed to download output file %s: %v", outputPath, downloadErr)
		return nil, fmt.Errorf("fetch logs via SFAPI: %w; download output file %s: %v", err, outputPath, downloadErr)
	}
	return data, nil
}

type cancelOnCloseReadCloser struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnCloseReadCloser) Close() error {
	if c.cancel != nil {
		c.cancel()
	}
	return c.ReadCloser.Close()
}

type iriFileStatter interface {
	StatFile(ctx context.Context, resourceSelector, remotePath string) (iri.FileStat, error)
}

func (p *NerscProvider) followSFAPIPodLogs(ctx context.Context, client jobClient, key string, state podJobState, opts *corev1.PodLogOptions) io.ReadCloser {
	followCtx, cancel := context.WithCancel(ctx)
	reader, writer := io.Pipe()
	pollInterval := p.effectiveLogPollInterval()
	go func() {
		defer cancel()
		defer writer.Close()

		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()

		for {
			status, err := client.GetJobStatus(followCtx, state.jobID)
			if err != nil {
				_ = writer.CloseWithError(err)
				return
			}
			if isTerminalJobStatus(status) {
				data, err := fetchSFAPIPodLogs(followCtx, client, key, state)
				if err != nil {
					_ = writer.CloseWithError(err)
					return
				}
				data = applyPodLogOptions(data, opts)
				if len(data) > 0 {
					_, _ = writer.Write(data)
				}
				return
			}

			select {
			case <-followCtx.Done():
				_ = writer.CloseWithError(followCtx.Err())
				return
			case <-ticker.C:
			}
		}
	}()
	return &cancelOnCloseReadCloser{ReadCloser: reader, cancel: cancel}
}

func (p *NerscProvider) getIRIPodLogs(ctx context.Context, iriClient iriJobClient, state podJobState, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
	logPath, statusInfo, err := resolveIRILogPath(ctx, iriClient, state)
	if err != nil {
		return nil, err
	}

	computeSelector := iri.NormalizeComputeSelector(state.computeResource)
	fsSelector := state.filesystemResource

	if opts != nil && opts.TailLines != nil {
		if *opts.TailLines <= 0 {
			return io.NopCloser(strings.NewReader("")), nil
		}
		out, err := iriClient.TailFile(ctx, fsSelector, logPath, opts.TailLines, nil)
		if err != nil {
			if isMissingRemoteFileError(err) && isJobNonTerminal(ctx, iriClient, computeSelector, state.jobID, statusInfo) {
				return io.NopCloser(strings.NewReader("")), nil
			}
			return nil, err
		}
		return io.NopCloser(bytes.NewReader(applyLimitBytes([]byte(out), opts))), nil
	}

	maxBytes := int64(maxIRIOneShotLogBytes)
	if opts != nil && opts.LimitBytes != nil {
		if *opts.LimitBytes <= 0 {
			return io.NopCloser(strings.NewReader("")), nil
		}
		maxBytes = *opts.LimitBytes
	}

	var (
		buf    bytes.Buffer
		offset int64
	)
	for int64(buf.Len()) < maxBytes {
		remaining := maxBytes - int64(buf.Len())
		reqSize := iri.MaxInlineTransferBytes
		if remaining < reqSize {
			reqSize = remaining
		}
		chunk, err := iriClient.ViewFile(ctx, fsSelector, logPath, offset, reqSize)
		if err != nil {
			if offset == 0 && isMissingRemoteFileError(err) && isJobNonTerminal(ctx, iriClient, computeSelector, state.jobID, statusInfo) {
				return io.NopCloser(strings.NewReader("")), nil
			}
			return nil, err
		}
		if len(chunk) == 0 {
			break
		}
		if int64(len(chunk)) > remaining {
			chunk = chunk[:remaining]
		}
		buf.WriteString(chunk)
		offset += int64(len(chunk))
		if int64(len(chunk)) < reqSize {
			break
		}
	}

	return io.NopCloser(bytes.NewReader(buf.Bytes())), nil
}

func (p *NerscProvider) followIRIPodLogs(ctx context.Context, iriClient iriJobClient, state podJobState, opts *corev1.PodLogOptions) io.ReadCloser {
	followCtx, cancel := context.WithCancel(ctx)
	reader, writer := io.Pipe()
	pollInterval := p.effectiveLogPollInterval()
	go func() {
		defer cancel()
		defer writer.Close()

		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()

		computeSelector := iri.NormalizeComputeSelector(state.computeResource)
		fsSelector := state.filesystemResource
		logPath := strings.TrimSpace(state.stdoutPath)
		if logPath == "" {
			if candidate := strings.TrimSpace(scripts.OutputPathForPod(state.pod)); path.IsAbs(candidate) {
				logPath = candidate
			}
		}

		var (
			offset                int64
			totalWritten          int64
			initialOffsetResolved = opts == nil || opts.TailLines == nil
		)

		for {
			info, err := iriClient.GetJobStatus(followCtx, computeSelector, state.jobID)
			if err != nil {
				_ = writer.CloseWithError(err)
				return
			}
			if logPath == "" && strings.TrimSpace(info.StdoutPath) != "" {
				logPath = strings.TrimSpace(info.StdoutPath)
			}

			if info.State != "pending" {
				if logPath == "" {
					logPath = strings.TrimSpace(scripts.OutputPathForPod(state.pod))
				}
				if logPath == "" {
					if info.IsTerminal() {
						_ = writer.CloseWithError(fmt.Errorf("unable to determine stdout log path for job %s", state.jobID))
						return
					}
				} else {
					skipViewUntilNextTick := false
					if !initialOffsetResolved {
						if statter, ok := iriClient.(iriFileStatter); ok {
							st, statErr := statter.StatFile(followCtx, fsSelector, logPath)
							if statErr != nil {
								if isMissingRemoteFileError(statErr) && !info.IsTerminal() {
									skipViewUntilNextTick = true
								} else {
									_ = writer.CloseWithError(statErr)
									return
								}
							} else {
								initialOffsetResolved = true
								if st.Size > 0 {
									if *opts.TailLines > 0 {
										tailed, tailErr := iriClient.TailFile(followCtx, fsSelector, logPath, opts.TailLines, nil)
										if tailErr != nil {
											_ = writer.CloseWithError(tailErr)
											return
										}
										data := []byte(tailed)
										if opts.LimitBytes != nil {
											if *opts.LimitBytes <= 0 {
												return
											}
											if int64(len(data)) > *opts.LimitBytes {
												data = data[:*opts.LimitBytes]
											}
										}
										if len(data) > 0 {
											if _, wErr := writer.Write(data); wErr != nil {
												return
											}
											totalWritten += int64(len(data))
											if opts.LimitBytes != nil && totalWritten >= *opts.LimitBytes {
												return
											}
										}
									}
									offset = st.Size
								}
							}
						}
					}

					drainedEOF := false
					for !skipViewUntilNextTick {
						reqSize := iri.MaxInlineTransferBytes
						if opts != nil && opts.LimitBytes != nil {
							rem := *opts.LimitBytes - totalWritten
							if rem <= 0 {
								return
							}
							if rem < reqSize {
								reqSize = rem
							}
						}

						chunk, viewErr := iriClient.ViewFile(followCtx, fsSelector, logPath, offset, reqSize)
						if viewErr != nil {
							if isMissingRemoteFileError(viewErr) && !info.IsTerminal() {
								break
							}
							_ = writer.CloseWithError(viewErr)
							return
						}

						if len(chunk) > 0 {
							data := []byte(chunk)
							if !initialOffsetResolved && offset == 0 && opts != nil && opts.TailLines != nil && int64(len(chunk)) < reqSize {
								data = tailLinesBytes(data, *opts.TailLines)
								initialOffsetResolved = true
							}
							if len(data) > 0 {
								if _, wErr := writer.Write(data); wErr != nil {
									return
								}
								totalWritten += int64(len(data))
							}
							offset += int64(len(chunk))
						}

						if int64(len(chunk)) < reqSize {
							drainedEOF = true
							break
						}
					}

					if info.IsTerminal() && drainedEOF {
						return
					}
				}
			}

			select {
			case <-followCtx.Done():
				_ = writer.CloseWithError(followCtx.Err())
				return
			case <-ticker.C:
			}
		}
	}()
	return &cancelOnCloseReadCloser{ReadCloser: reader, cancel: cancel}
}

func resolveIRILogPath(ctx context.Context, iriClient iriJobClient, state podJobState) (string, *iri.JobStatusInfo, error) {
	if p := strings.TrimSpace(state.stdoutPath); p != "" && path.IsAbs(p) {
		return p, nil, nil
	}
	if p := strings.TrimSpace(scripts.OutputPathForPod(state.pod)); p != "" && path.IsAbs(p) {
		return p, nil, nil
	}

	computeSelector := iri.NormalizeComputeSelector(state.computeResource)
	info, err := iriClient.GetJobStatus(ctx, computeSelector, state.jobID)
	if err != nil {
		return "", nil, err
	}
	if p := strings.TrimSpace(info.StdoutPath); p != "" {
		return p, &info, nil
	}
	if p := strings.TrimSpace(state.stdoutPath); p != "" {
		return p, &info, nil
	}
	if p := strings.TrimSpace(scripts.OutputPathForPod(state.pod)); p != "" {
		return p, &info, nil
	}
	return "", &info, fmt.Errorf("unable to determine stdout log path for job %s", state.jobID)
}

func isJobNonTerminal(ctx context.Context, iriClient iriJobClient, computeSelector, jobID string, cached *iri.JobStatusInfo) bool {
	if cached != nil {
		return !cached.IsTerminal()
	}
	info, err := iriClient.GetJobStatus(ctx, computeSelector, jobID)
	if err != nil {
		return false
	}
	return !info.IsTerminal()
}

func isMissingRemoteFileError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "discover ") || strings.Contains(msg, "resource ") {
		return false
	}
	if iri.IsStatus(err, http.StatusNotFound) {
		return true
	}
	return strings.Contains(msg, "no such file") ||
		strings.Contains(msg, "filenotfounderror") ||
		strings.Contains(msg, "file not found") ||
		strings.Contains(msg, "does not exist") ||
		strings.Contains(msg, "enoent")
}

func applyPodLogOptions(data []byte, opts *corev1.PodLogOptions) []byte {
	if opts == nil || len(data) == 0 {
		if opts != nil && ((opts.TailLines != nil && *opts.TailLines <= 0) || (opts.LimitBytes != nil && *opts.LimitBytes <= 0)) {
			return nil
		}
		return data
	}
	if opts.TailLines != nil {
		data = tailLinesBytes(data, *opts.TailLines)
	}
	return applyLimitBytes(data, opts)
}

func applyLimitBytes(data []byte, opts *corev1.PodLogOptions) []byte {
	if opts == nil || opts.LimitBytes == nil {
		return data
	}
	if *opts.LimitBytes <= 0 {
		return nil
	}
	if int64(len(data)) > *opts.LimitBytes {
		return data[:*opts.LimitBytes]
	}
	return data
}

func tailLinesBytes(data []byte, n int64) []byte {
	if len(data) == 0 || n <= 0 {
		return nil
	}
	searchEnd := len(data)
	if data[searchEnd-1] == '\n' {
		searchEnd--
	}
	var lines int64
	for i := searchEnd - 1; i >= 0; i-- {
		if data[i] == '\n' {
			lines++
			if lines == n {
				return data[i+1:]
			}
		}
	}
	return data
}

func (p *NerscProvider) RunInContainer(ctx context.Context, namespace, name, container string, cmd []string, attach interface{}) error {
	return fmt.Errorf("exec not supported for HPC jobs")
}

func (p *NerscProvider) GetContainerLogs(ctx context.Context, namespace, name, container string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
	return p.GetPodLogs(ctx, namespace, name, container, opts)
}

func (p *NerscProvider) NodeConditions(ctx context.Context) []corev1.NodeCondition {
	return []corev1.NodeCondition{
		{
			Type:               corev1.NodeReady,
			Status:             corev1.ConditionTrue,
			LastHeartbeatTime:  metav1.NewTime(time.Now()),
			LastTransitionTime: metav1.NewTime(time.Now()),
			Reason:             "KubeletReady",
			Message:            "NERSC provider is ready",
		},
	}
}

func (p *NerscProvider) NodeAddresses(ctx context.Context) []corev1.NodeAddress {
	address := strings.TrimSpace(p.nodeAddress)
	if address == "" {
		address = "127.0.0.1"
	}
	return []corev1.NodeAddress{
		{
			Type:    corev1.NodeInternalIP,
			Address: address,
		},
		{
			Type:    corev1.NodeHostName,
			Address: p.nodeName,
		},
	}
}

func (p *NerscProvider) NodeDaemonEndpoints(ctx context.Context) *corev1.NodeDaemonEndpoints {
	return &corev1.NodeDaemonEndpoints{
		KubeletEndpoint: corev1.DaemonEndpoint{
			Port: 10250,
		},
	}
}

func (p *NerscProvider) OperatingSystem() string {
	return "linux"
}

func (p *NerscProvider) Ping(ctx context.Context) error {
	if p.effectiveDefaultBackend() == BackendIRI {
		if p.iriClientFactory != nil {
			_, err := p.iriClientFactory("").ComputeResources(ctx)
			return err
		}
		if p.iriService != nil {
			_, err := p.iriService.Client("").ComputeResources(ctx)
			return err
		}
	}
	return nil
}

func (p *NerscProvider) NotifyNodeStatus(ctx context.Context, cb func(*corev1.Node)) {
	go func() {
		cb(p.nodeStatus(ctx))

		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				cb(p.nodeStatus(ctx))
			}
		}
	}()
}

func (p *NerscProvider) nodeStatus(ctx context.Context) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   p.nodeName,
			Labels: VirtualNodeLabels(p.nodeName),
		},
		Status: corev1.NodeStatus{
			Conditions:      p.NodeConditions(ctx),
			Addresses:       p.NodeAddresses(ctx),
			DaemonEndpoints: *p.NodeDaemonEndpoints(ctx),
			NodeInfo: corev1.NodeSystemInfo{
				OperatingSystem: p.OperatingSystem(),
				Architecture:    "amd64",
				KubeletVersion:  "v1.29.0-vk",
			},
			Capacity: corev1.ResourceList{
				corev1.ResourceCPU:    *resource.NewQuantity(1000, resource.DecimalSI),
				corev1.ResourceMemory: *resource.NewQuantity(1000*1024*1024*1024, resource.BinarySI),
				corev1.ResourcePods:   *resource.NewQuantity(1000, resource.DecimalSI),
			},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    *resource.NewQuantity(1000, resource.DecimalSI),
				corev1.ResourceMemory: *resource.NewQuantity(1000*1024*1024*1024, resource.BinarySI),
				corev1.ResourcePods:   *resource.NewQuantity(1000, resource.DecimalSI),
			},
		},
	}
}

func detectStatefulSet(pod *corev1.Pod) (string, int) {
	for _, owner := range pod.OwnerReferences {
		if owner.Kind == "StatefulSet" {
			parts := strings.Split(pod.Name, "-")
			if len(parts) > 1 {
				if ord, err := strconv.Atoi(parts[len(parts)-1]); err == nil {
					return owner.Name, ord
				}
			}
			return owner.Name, 0
		}
	}
	return "", 0
}

func projectFromSlurmAccount(pod *corev1.Pod) string {
	return getAnnotation(pod, annotationSlurmAccount)
}

func podKey(pod *corev1.Pod) string {
	return fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
}

func mapJobStatusToPodPhase(status string) corev1.PodPhase {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "pending", "queued", "new", "held":
		return corev1.PodPending
	case "running", "active":
		return corev1.PodRunning
	case "completed", "success", "succeeded":
		return corev1.PodSucceeded
	case "failed", "error", "cancelled", "canceled":
		return corev1.PodFailed
	default:
		return corev1.PodPending
	}
}

func isTerminalJobStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "completed", "success", "succeeded", "failed", "error", "cancelled", "canceled":
		return true
	default:
		return false
	}
}
