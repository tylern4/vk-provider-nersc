package provider

import (
	"context"
	"fmt"
	"log"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"

	globusapi "vk-provider-nersc/pkg/globus"
	"vk-provider-nersc/pkg/iri"
)

const (
	annotationIRIInputSource  = "nersc.iri/inputSource"
	annotationIRIOutputDest   = "nersc.iri/outputDest"
	annotationIRIStageOut     = "nersc.iri/stageOut"
	annotationIRITransferMode = "nersc.iri/transferMode"
	annotationIRIScratchBase  = "nersc.iri/scratchBase"
	annotationIRIStageVolume  = "nersc.iri/stageVolume"
	annotationIRIInputVolume  = "nersc.iri/inputVolume"
	annotationIRIOutputVolume = "nersc.iri/outputVolume"
)

func buildStagingState(pod *corev1.Pod, jobScratchBase string, volumeScratchPaths map[string]string) (*podStagingState, error) {
	return buildStagingStateForBackend(pod, BackendSFAPI, jobScratchBase, volumeScratchPaths)
}

func buildStagingStateForBackend(pod *corev1.Pod, backend BackendType, jobScratchBase string, volumeScratchPaths map[string]string) (*podStagingState, error) {
	transferMode, modeAnnotation, err := getTransferModeForBackend(pod, backend)
	if err != nil {
		return nil, err
	}

	inputAnnotations := orderedBackendAnnotations(backend, annotationIRIInputSource, annotationInputSource)
	outputAnnotations := orderedBackendAnnotations(backend, annotationIRIOutputDest, annotationOutputDest)

	inputSource, inputSourceAnnotation := getTransferLocationAnnotation(
		pod, transferMode, annotationGlobusInputSource, inputAnnotations...,
	)
	outputDest, outputDestAnnotation := getTransferLocationAnnotation(
		pod, transferMode, annotationGlobusOutputDest, outputAnnotations...,
	)
	stageOut, err := getBackendBoolAnnotation(pod, backend, annotationIRIStageOut, annotationStageOut)
	if err != nil {
		return nil, err
	}

	if inputSource == "" && !stageOut {
		return nil, nil
	}

	_, scratchAnnotation := getBackendAnnotation(pod, backend, annotationIRIScratchBase, annotationScratchBase)
	if (transferMode == stagingTransferModeGlobus || transferMode == stagingTransferModeSFAPI || transferMode == stagingTransferModeIRI) &&
		(!path.IsAbs(jobScratchBase) || strings.Contains(jobScratchBase, "$")) {
		return nil, fmt.Errorf("%s=%s requires %s to be a concrete absolute path, not %q",
			modeAnnotation, transferMode, scratchAnnotation, jobScratchBase)
	}

	state := &podStagingState{transferMode: transferMode}
	stagingCollectionID := getAnnotation(pod, annotationGlobusStagingCollectionID)
	if transferMode == stagingTransferModeGlobus {
		if getAnnotation(pod, annotationGlobusCredentialSecretName) == "" {
			return nil, fmt.Errorf("%s is required for Globus staging", annotationGlobusCredentialSecretName)
		}
		if stagingCollectionID == "" {
			return nil, fmt.Errorf("%s is required for Globus staging", annotationGlobusStagingCollectionID)
		}
		if _, err := uuid.Parse(stagingCollectionID); err != nil {
			return nil, fmt.Errorf("%s must be a Globus collection UUID: %w", annotationGlobusStagingCollectionID, err)
		}
	}

	if inputSource != "" {
		inputStagePath, err := resolveStagePathForBackend(
			pod, backend, jobScratchBase, volumeScratchPaths, annotationIRIInputVolume, annotationInputVolume,
		)
		if err != nil {
			return nil, err
		}
		switch transferMode {
		case stagingTransferModeGlobus:
			input, err := parseGlobusLocation(inputSource)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", inputSourceAnnotation, err)
			}
			state.inputSource = input
			state.inputTargetDir = inputStagePath
		case stagingTransferModeSFAPI, stagingTransferModeIRI:
			inputPath, err := parseLocalTransferPath(inputSource)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", inputSourceAnnotation, err)
			}
			state.inputLocalPath = inputPath
			state.inputTargetDir = inputStagePath
			state.inputTargetPath = path.Join(inputStagePath, filepath.Base(inputPath))
		}
	}

	if stageOut {
		outputStagePath, err := resolveStagePathForBackend(
			pod, backend, jobScratchBase, volumeScratchPaths, annotationIRIOutputVolume, annotationOutputVolume,
		)
		if err != nil {
			return nil, err
		}
		if outputDest == "" {
			_, stageOutAnn := getBackendAnnotation(pod, backend, annotationIRIStageOut, annotationStageOut)
			return nil, fmt.Errorf("%s must be set when %s is true", outputDestAnnotation, stageOutAnn)
		}
		switch transferMode {
		case stagingTransferModeGlobus:
			output, err := parseGlobusLocation(outputDest)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", outputDestAnnotation, err)
			}
			state.outputDest = output
			state.outputSourceDir = outputStagePath
			state.outputRequest = &globusapi.TransferRequest{
				SourceCollection:      stagingCollectionID,
				DestinationCollection: output.Endpoint,
				SourcePath:            outputStagePath,
				DestinationPath:       output.Path,
				Label:                 "vk-provider-nersc stage-out " + podKey(pod),
				Recursive:             true,
			}
		case stagingTransferModeSFAPI, stagingTransferModeIRI:
			outputPath, err := parseLocalTransferPath(outputDest)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", outputDestAnnotation, err)
			}
			state.outputLocalPath = outputPath
			state.outputSourceDir = outputStagePath
			state.outputSourcePath = path.Join(outputStagePath, filepath.Base(outputPath))
		}
	}

	return state, nil
}

func orderedBackendAnnotations(backend BackendType, iriKey, sfKey string) []string {
	// Always prefer nersc.iri/* if set on the pod; when neither is set, legacyAnnotations[0]
	// is used as the canonical annotation name in validation errors for that backend.
	if backend == BackendIRI {
		return []string{iriKey, sfKey}
	}
	return []string{sfKey, iriKey}
}

func getBackendAnnotation(pod *corev1.Pod, backend BackendType, iriKey, sfKey string) (string, string) {
	if v := getAnnotation(pod, iriKey); v != "" {
		return v, iriKey
	}
	if v := getAnnotation(pod, sfKey); v != "" {
		return v, sfKey
	}
	if backend == BackendIRI {
		return "", iriKey
	}
	return "", sfKey
}

func getBackendBoolAnnotation(pod *corev1.Pod, backend BackendType, iriKey, sfKey string) (bool, error) {
	value, usedKey := getBackendAnnotation(pod, backend, iriKey, sfKey)
	if value == "" {
		return false, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean: %w", usedKey, err)
	}
	return parsed, nil
}

func getTransferLocationAnnotation(pod *corev1.Pod, transferMode stagingTransferMode, globusAnnotation string, legacyAnnotations ...string) (string, string) {
	if transferMode == stagingTransferModeGlobus {
		if value := getAnnotation(pod, globusAnnotation); value != "" {
			return value, globusAnnotation
		}
		// Check nersc.iri/* first if present among legacyAnnotations, then remaining keys.
		for _, ann := range legacyAnnotations {
			if strings.HasPrefix(ann, "nersc.iri/") {
				if value := getAnnotation(pod, ann); value != "" {
					return value, ann
				}
			}
		}
		for _, ann := range legacyAnnotations {
			if value := getAnnotation(pod, ann); value != "" {
				return value, ann
			}
		}
		return "", globusAnnotation
	}

	for _, ann := range legacyAnnotations {
		if strings.HasPrefix(ann, "nersc.iri/") {
			if value := getAnnotation(pod, ann); value != "" {
				return value, ann
			}
		}
	}
	for _, ann := range legacyAnnotations {
		if value := getAnnotation(pod, ann); value != "" {
			return value, ann
		}
	}
	if len(legacyAnnotations) > 0 {
		return "", legacyAnnotations[0]
	}
	return "", globusAnnotation
}

func (s *podStagingState) hasStageOut() bool {
	return s != nil && (s.outputRequest != nil || s.outputLocalPath != "")
}

func getTransferModeForBackend(pod *corev1.Pod, backend BackendType) (stagingTransferMode, string, error) {
	raw, modeAnnotation := getBackendAnnotation(pod, backend, annotationIRITransferMode, annotationTransferMode)
	mode := strings.ToLower(strings.TrimSpace(raw))
	switch mode {
	case "", string(stagingTransferModeGlobus):
		return stagingTransferModeGlobus, modeAnnotation, nil
	case string(stagingTransferModeIRI):
		if backend == BackendSFAPI {
			return "", modeAnnotation, fmt.Errorf(`transferMode="iri" requires backend "iri" (%s)`, modeAnnotation)
		}
		return stagingTransferModeIRI, modeAnnotation, nil
	case string(stagingTransferModeSFAPI):
		if backend == BackendIRI {
			return stagingTransferModeIRI, modeAnnotation, nil
		}
		return stagingTransferModeSFAPI, modeAnnotation, nil
	default:
		return "", modeAnnotation, fmt.Errorf("%s must be one of %q, %q, or %q",
			modeAnnotation, stagingTransferModeGlobus, stagingTransferModeIRI, stagingTransferModeSFAPI)
	}
}

func parseGlobusLocation(raw string) (*globusLocation, error) {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, fmt.Errorf("invalid Globus URI: %w", err)
	}
	if parsed.Scheme != "globus" {
		return nil, fmt.Errorf("expected globus:// endpoint URI")
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("missing Globus endpoint")
	}
	if parsed.User != nil || parsed.Port() != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, fmt.Errorf("Globus URI must contain only a collection UUID and path")
	}
	if _, err := uuid.Parse(parsed.Host); err != nil {
		return nil, fmt.Errorf("Globus collection must be a UUID: %w", err)
	}
	if parsed.Path == "" || parsed.Path == "/" {
		return nil, fmt.Errorf("missing Globus path")
	}
	return &globusLocation{
		Endpoint: parsed.Host,
		Path:     parsed.Path,
	}, nil
}

func parseLocalTransferPath(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", fmt.Errorf("missing local file path")
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid local file path: %w", err)
	}
	switch parsed.Scheme {
	case "":
		return raw, nil
	case "file":
		if parsed.Host != "" {
			return "", fmt.Errorf("file:// URIs must not include a host")
		}
		if parsed.Path == "" {
			return "", fmt.Errorf("missing file path")
		}
		return parsed.Path, nil
	default:
		return "", fmt.Errorf("expected a provider-local path or file:// URI")
	}
}

func resolveStagePathForBackend(
	pod *corev1.Pod,
	backend BackendType,
	jobScratchBase string,
	volumeScratchPaths map[string]string,
	iriSpecificAnnotation, sfSpecificAnnotation string,
) (string, error) {
	specificVal, specificUsed := getBackendAnnotation(pod, backend, iriSpecificAnnotation, sfSpecificAnnotation)
	annotationUsed := specificUsed
	stageVolume := specificVal
	if stageVolume == "" {
		stageVal, stageUsed := getBackendAnnotation(pod, backend, annotationIRIStageVolume, annotationStageVolume)
		if stageVal != "" {
			stageVolume = stageVal
			annotationUsed = stageUsed
		}
	}
	if stageVolume != "" {
		volPath, ok := volumeScratchPaths[stageVolume]
		if !ok {
			return "", fmt.Errorf("%s references unknown volume %q", annotationUsed, stageVolume)
		}
		return volPath, nil
	}

	if len(volumeScratchPaths) == 0 {
		return jobScratchBase, nil
	}
	if len(volumeScratchPaths) == 1 {
		for _, volPath := range volumeScratchPaths {
			return volPath, nil
		}
	}

	volumeNames := make([]string, 0, len(volumeScratchPaths))
	for name := range volumeScratchPaths {
		volumeNames = append(volumeNames, name)
	}
	sort.Strings(volumeNames)
	_, stageUsed := getBackendAnnotation(pod, backend, annotationIRIStageVolume, annotationStageVolume)
	return "", fmt.Errorf("%s or %s is required when staging with multiple volumes: %s",
		specificUsed, stageUsed, strings.Join(volumeNames, ", "))
}

func getAnnotation(pod *corev1.Pod, key string) string {
	if pod == nil || pod.Annotations == nil {
		return ""
	}
	return strings.TrimSpace(pod.Annotations[key])
}

func (p *NerscProvider) stageInputSFAPI(ctx context.Context, client jobClient, key string, staging *podStagingState, pod *corev1.Pod) error {
	switch {
	case staging == nil:
		return nil
	case staging.inputSource != nil:
		return p.stageInputGlobus(ctx, key, staging, pod)
	case staging.inputLocalPath != "":
		localPath, err := p.resolveStageInLocalPath(staging.inputLocalPath, BackendSFAPI)
		if err != nil {
			return fmt.Errorf("stage input for pod %s: %w", key, err)
		}
		file, err := os.Open(localPath)
		if err != nil {
			return fmt.Errorf("stage input for pod %s: open %s: %w", key, localPath, err)
		}
		defer file.Close()

		info, err := file.Stat()
		if err != nil {
			return fmt.Errorf("stage input for pod %s: stat %s: %w", key, localPath, err)
		}
		if info.IsDir() {
			return fmt.Errorf("stage input for pod %s: %s is a directory; SFAPI transfer mode supports single files", key, localPath)
		}
		targetDir := path.Dir(staging.inputTargetPath)
		if err := p.createRemoteDir(ctx, client, targetDir); err != nil {
			return fmt.Errorf("stage input for pod %s: %w", key, err)
		}
		if err := client.UploadFile(ctx, "perlmutter", staging.inputTargetPath, filepath.Base(localPath), file); err != nil {
			return fmt.Errorf("stage input for pod %s: upload %s to %s: %w", key, localPath, staging.inputTargetPath, err)
		}
		log.Printf("Pod %s input file %s uploaded to %s via SFAPI utilities", key, localPath, staging.inputTargetPath)
	}
	return nil
}

func (p *NerscProvider) stageInputIRI(ctx context.Context, iriClient iriJobClient, fsSelector, key string, staging *podStagingState, pod *corev1.Pod) error {
	switch {
	case staging == nil:
		return nil
	case staging.inputSource != nil:
		return p.stageInputGlobus(ctx, key, staging, pod)
	case staging.inputLocalPath != "":
		localPath, err := p.resolveStageInLocalPath(staging.inputLocalPath, BackendIRI)
		if err != nil {
			return fmt.Errorf("stage input for pod %s: %w", key, err)
		}
		file, err := os.Open(localPath)
		if err != nil {
			return fmt.Errorf("stage input for pod %s: open %s: %w", key, localPath, err)
		}
		defer file.Close()

		info, err := file.Stat()
		if err != nil {
			return fmt.Errorf("stage input for pod %s: stat %s: %w", key, localPath, err)
		}
		if info.IsDir() {
			return fmt.Errorf("stage input for pod %s: %s is a directory; IRI inline transfer mode supports single files (<= 5 MiB)", key, localPath)
		}
		if info.Size() > iri.MaxInlineTransferBytes {
			return fmt.Errorf(
				"stage input for pod %s: %s is %d bytes, exceeding IRI inline transfer limit of %d bytes (5 MiB); use transferMode=%q for larger files",
				key, localPath, info.Size(), iri.MaxInlineTransferBytes, stagingTransferModeGlobus,
			)
		}

		targetDir := path.Dir(staging.inputTargetPath)
		if err := iriClient.Mkdir(ctx, fsSelector, targetDir, true); err != nil {
			return fmt.Errorf("stage input for pod %s: %w", key, err)
		}
		if err := iriClient.UploadFile(ctx, fsSelector, staging.inputTargetPath, filepath.Base(localPath), file); err != nil {
			return fmt.Errorf("stage input for pod %s: upload %s to %s: %w", key, localPath, staging.inputTargetPath, err)
		}
		log.Printf("Pod %s input file %s uploaded to %s via IRI filesystem API", key, localPath, staging.inputTargetPath)
	}
	return nil
}

func (p *NerscProvider) stageInputGlobus(ctx context.Context, key string, staging *podStagingState, pod *corev1.Pod) error {
	globusClient, err := p.globusClientForPod(ctx, pod)
	if err != nil {
		return fmt.Errorf("stage input for pod %s: %w", key, err)
	}
	transferID, err := p.startAndWaitForTransfer(ctx, globusClient, globusapi.TransferRequest{
		SourceCollection:      staging.inputSource.Endpoint,
		DestinationCollection: getAnnotation(pod, annotationGlobusStagingCollectionID),
		SourcePath:            staging.inputSource.Path,
		DestinationPath:       staging.inputTargetDir,
		Label:                 "vk-provider-nersc stage-in " + key,
		Recursive:             true,
	})
	if err != nil {
		return fmt.Errorf("stage input for pod %s: %w", key, err)
	}
	staging.inputTransferID = transferID
	log.Printf("Pod %s input staged with Globus transfer %s", key, transferID)
	return nil
}

func (p *NerscProvider) startAndWaitForTransfer(ctx context.Context, client GlobusTransferClient, req globusapi.TransferRequest) (string, error) {
	transferID, err := client.StartTransfer(ctx, req)
	if err != nil {
		return "", err
	}
	timeout := p.transferTimeout
	if timeout <= 0 {
		timeout = defaultTransferTimeout
	}
	pollInterval := p.transferPollInterval
	if pollInterval <= 0 {
		pollInterval = defaultTransferPollInterval
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	for {
		result, err := client.GetTask(waitCtx, transferID)
		if err != nil {
			return transferID, err
		}
		done, failed := result.IsComplete()
		if done && failed {
			return transferID, fmt.Errorf("globus transfer %s failed: %s", transferID, result.Summary())
		}
		if done {
			return transferID, nil
		}

		timer := time.NewTimer(pollInterval)
		select {
		case <-waitCtx.Done():
			timer.Stop()
			return transferID, fmt.Errorf("globus transfer %s timed out after %s", transferID, timeout)
		case <-timer.C:
		}
	}
}

func (p *NerscProvider) reconcileStageOut(ctx context.Context, key, token string) corev1.PodStatus {
	staging, status, outputErr, claimed := p.claimStageOutStart(key)
	if !claimed {
		switch status {
		case transferSucceeded:
			return podStatus(corev1.PodSucceeded, "StageOutComplete", "Output data staged out")
		case transferFailed:
			return podStatus(corev1.PodFailed, "StageOutFailed", outputErr)
		case transferStarting:
			return podStatus(corev1.PodRunning, "StageOutStarting", "Starting output data transfer")
		}
	}

	switch staging.transferMode {
	case stagingTransferModeSFAPI:
		client, err := p.clientForToken(token)
		if err != nil {
			msg := fmt.Sprintf("create Superfacility client: %v", err)
			p.setStageOutStatus(key, transferFailed, "", msg)
			return podStatus(corev1.PodFailed, "StageOutFailed", msg)
		}
		return p.reconcileSFAPIStageOut(ctx, key, client, staging, claimed)
	case stagingTransferModeIRI:
		iriClient, err := p.iriClientForToken(token)
		if err != nil {
			msg := fmt.Sprintf("create IRI client: %v", err)
			p.setStageOutStatus(key, transferFailed, "", msg)
			return podStatus(corev1.PodFailed, "StageOutFailed", msg)
		}
		var fsSelector string
		if state, ok := p.jobStateForPodKey(key); ok {
			fsSelector = state.filesystemResource
		}
		return p.reconcileIRIStageOut(ctx, key, iriClient, fsSelector, staging, claimed)
	}

	state, exists := p.jobStateForPodKey(key)
	if !exists || state.pod == nil {
		msg := "stored pod is unavailable for Globus stage-out"
		p.setStageOutStatus(key, transferFailed, "", msg)
		return podStatus(corev1.PodFailed, "StageOutFailed", msg)
	}
	globusClient, err := p.globusClientForPod(ctx, state.pod)
	if err != nil {
		msg := fmt.Sprintf("create Globus client: %v", err)
		p.setStageOutStatus(key, transferFailed, "", msg)
		return podStatus(corev1.PodFailed, "StageOutFailed", msg)
	}

	transferID := staging.outputTransferID
	if claimed {
		req := *staging.outputRequest
		transferID, err = globusClient.StartTransfer(ctx, req)
		if err != nil {
			msg := fmt.Sprintf("start output transfer: %v", err)
			p.setStageOutStatus(key, transferFailed, "", msg)
			return podStatus(corev1.PodFailed, "StageOutFailed", msg)
		}
		p.setStageOutStatus(key, transferRunning, transferID, "")
		log.Printf("Pod %s output stage-out started as Globus transfer %s", key, transferID)
	}

	result, err := globusClient.GetTask(ctx, transferID)
	if err != nil {
		msg := fmt.Sprintf("check output transfer %s: %v", transferID, err)
		p.setStageOutStatus(key, transferFailed, transferID, msg)
		return podStatus(corev1.PodFailed, "StageOutFailed", msg)
	}
	done, failed := result.IsComplete()
	if done && failed {
		msg := fmt.Sprintf("globus transfer %s failed: %s", transferID, result.Summary())
		p.setStageOutStatus(key, transferFailed, transferID, msg)
		return podStatus(corev1.PodFailed, "StageOutFailed", msg)
	}
	if done {
		p.setStageOutStatus(key, transferSucceeded, transferID, "")
		return podStatus(corev1.PodSucceeded, "StageOutComplete", "Output data staged out")
	}

	return podStatus(corev1.PodRunning, "StageOutRunning", fmt.Sprintf("Output transfer %s is still running", transferID))
}

func (p *NerscProvider) globusClientForPod(ctx context.Context, pod *corev1.Pod) (GlobusTransferClient, error) {
	if p.globusClientResolver == nil {
		return nil, fmt.Errorf("Globus client resolver is not configured")
	}
	return p.globusClientResolver.ClientForPod(ctx, pod)
}

func (p *NerscProvider) reconcileSFAPIStageOut(ctx context.Context, key string, client jobClient, staging podStagingState, claimed bool) corev1.PodStatus {
	if !claimed {
		return podStatus(corev1.PodRunning, "StageOutStarting", "Starting output data transfer")
	}
	localPath, realRoot, envName, err := p.resolveStageOutLocalPath(staging.outputLocalPath, BackendSFAPI)
	if err != nil {
		msg := fmt.Sprintf("resolve output destination: %v", err)
		p.setStageOutStatus(key, transferFailed, "", msg)
		return podStatus(corev1.PodFailed, "StageOutFailed", msg)
	}
	data, err := client.DownloadFile(ctx, "perlmutter", staging.outputSourcePath)
	if err != nil {
		msg := fmt.Sprintf("download output file %s: %v", staging.outputSourcePath, err)
		p.setStageOutStatus(key, transferFailed, "", msg)
		return podStatus(corev1.PodFailed, "StageOutFailed", msg)
	}
	writtenPath, err := writeStageOutFile(realRoot, localPath, envName, data)
	if err != nil {
		msg := fmt.Sprintf("write output file %s: %v", localPath, err)
		p.setStageOutStatus(key, transferFailed, "", msg)
		return podStatus(corev1.PodFailed, "StageOutFailed", msg)
	}
	p.setStageOutStatus(key, transferSucceeded, "", "")
	log.Printf("Pod %s output file %s downloaded to %s via SFAPI utilities", key, staging.outputSourcePath, writtenPath)
	return podStatus(corev1.PodSucceeded, "StageOutComplete", "Output data staged out")
}

func (p *NerscProvider) reconcileIRIStageOut(ctx context.Context, key string, iriClient iriJobClient, fsSelector string, staging podStagingState, claimed bool) corev1.PodStatus {
	if !claimed {
		return podStatus(corev1.PodRunning, "StageOutStarting", "Starting output data transfer")
	}
	localPath, realRoot, envName, err := p.resolveStageOutLocalPath(staging.outputLocalPath, BackendIRI)
	if err != nil {
		msg := fmt.Sprintf("resolve output destination: %v", err)
		p.setStageOutStatus(key, transferFailed, "", msg)
		return podStatus(corev1.PodFailed, "StageOutFailed", msg)
	}
	data, err := iriClient.DownloadFile(ctx, fsSelector, staging.outputSourcePath)
	if err != nil {
		msg := fmt.Sprintf("download output file %s: %v", staging.outputSourcePath, err)
		p.setStageOutStatus(key, transferFailed, "", msg)
		return podStatus(corev1.PodFailed, "StageOutFailed", msg)
	}
	if int64(len(data)) > iri.MaxInlineTransferBytes {
		msg := fmt.Sprintf(
			"output file %s is %d bytes, exceeding IRI inline transfer limit of %d bytes (5 MiB)",
			staging.outputSourcePath, len(data), iri.MaxInlineTransferBytes,
		)
		p.setStageOutStatus(key, transferFailed, "", msg)
		return podStatus(corev1.PodFailed, "StageOutFailed", msg)
	}
	writtenPath, err := writeStageOutFile(realRoot, localPath, envName, data)
	if err != nil {
		msg := fmt.Sprintf("write output file %s: %v", localPath, err)
		p.setStageOutStatus(key, transferFailed, "", msg)
		return podStatus(corev1.PodFailed, "StageOutFailed", msg)
	}
	p.setStageOutStatus(key, transferSucceeded, "", "")
	log.Printf("Pod %s output file %s downloaded to %s via IRI filesystem API", key, staging.outputSourcePath, writtenPath)
	return podStatus(corev1.PodSucceeded, "StageOutComplete", "Output data staged out")
}

func (p *NerscProvider) claimStageOutStart(key string) (podStagingState, transferStatus, string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	staging := p.stagingMap[key]
	if staging == nil || !staging.hasStageOut() {
		return podStagingState{}, transferSucceeded, "", false
	}
	if staging.outputStatus == transferNotStarted {
		staging.outputStatus = transferStarting
		staging.outputError = ""
		return *staging, transferStarting, "", true
	}
	return *staging, staging.outputStatus, staging.outputError, false
}

func (p *NerscProvider) setStageOutStatus(key string, status transferStatus, transferID, outputErr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	staging := p.stagingMap[key]
	if staging == nil {
		return
	}
	staging.outputStatus = status
	if transferID != "" {
		staging.outputTransferID = transferID
	}
	staging.outputError = outputErr
}

func (p *NerscProvider) resolveLocalTransferPath(raw string) (string, error) {
	return p.resolveLocalTransferPathForBackend(raw, BackendSFAPI)
}

func (p *NerscProvider) resolveLocalTransferPathForBackend(raw string, backend BackendType) (string, error) {
	candidate, _, _, err := p.resolveLocalTransferPathWithRoot(raw, backend)
	return candidate, err
}

func (p *NerscProvider) resolveStageInLocalPath(raw string, backend BackendType) (string, error) {
	candidate, realRoot, envName, err := p.resolveLocalTransferPathWithRoot(raw, backend)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(candidate)
	if err != nil {
		return "", err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("local transfer path %q is a symlink, which is not allowed under %s", raw, envName)
	}
	realCandidate, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		return "", err
	}
	if !isStrictlyWithinRoot(realRoot, realCandidate) {
		return "", fmt.Errorf("local transfer path %q escapes %s", raw, envName)
	}
	return realCandidate, nil
}

func (p *NerscProvider) resolveStageOutLocalPath(raw string, backend BackendType) (string, string, string, error) {
	candidate, realRoot, envName, err := p.resolveLocalTransferPathWithRoot(raw, backend)
	if err != nil {
		return "", "", "", err
	}
	if info, err := os.Lstat(candidate); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return "", "", "", fmt.Errorf("local transfer path %q is a symlink, which is not allowed under %s", raw, envName)
		}
		if info.IsDir() {
			return "", "", "", fmt.Errorf("local transfer path %q is a directory", raw)
		}
	} else if !os.IsNotExist(err) {
		return "", "", "", err
	}
	return candidate, realRoot, envName, nil
}

func (p *NerscProvider) resolveLocalTransferPathWithRoot(raw string, backend BackendType) (string, string, string, error) {
	var root, envName string
	if backend == BackendIRI {
		root = firstNonEmpty(p.iriTransferLocalRoot, p.localTransferRoot)
		envName = "IRI_TRANSFER_LOCAL_ROOT"
		if root == "" {
			return "", "", "", fmt.Errorf("IRI inline transfer mode requires IRI_TRANSFER_LOCAL_ROOT (or SFAPI_TRANSFER_LOCAL_ROOT)")
		}
	} else {
		root = firstNonEmpty(p.localTransferRoot, p.iriTransferLocalRoot)
		envName = "SFAPI_TRANSFER_LOCAL_ROOT"
		if root == "" {
			return "", "", "", fmt.Errorf("SFAPI transfer mode requires SFAPI_TRANSFER_LOCAL_ROOT")
		}
	}
	if !filepath.IsAbs(root) {
		return "", "", "", fmt.Errorf("%s must be an absolute path", envName)
	}
	root = filepath.Clean(root)

	trimmedRaw := strings.TrimSpace(raw)
	if trimmedRaw == "" {
		return "", "", "", fmt.Errorf("local transfer path is empty")
	}
	candidate := trimmedRaw
	if !filepath.IsAbs(candidate) {
		candidate = filepath.Join(root, candidate)
	}
	candidate = filepath.Clean(candidate)

	if !filepath.IsAbs(trimmedRaw) && !isStrictlyWithinRoot(root, candidate) {
		return "", "", "", fmt.Errorf("local transfer path %q escapes %s", raw, envName)
	}

	realRoot, err := evalSymlinksExistingAncestor(root)
	if err != nil {
		return "", "", "", fmt.Errorf("resolve %s: %w", envName, err)
	}
	realCandidate, err := evalSymlinksExistingAncestor(candidate)
	if err != nil {
		return "", "", "", fmt.Errorf("resolve local transfer path %q: %w", raw, err)
	}
	if !isStrictlyWithinRoot(realRoot, realCandidate) {
		return "", "", "", fmt.Errorf("local transfer path %q escapes %s", raw, envName)
	}
	return candidate, realRoot, envName, nil
}

func writeStageOutFile(realRoot, localPath, envName string, data []byte) (string, error) {
	parentDir := filepath.Dir(localPath)
	if err := os.MkdirAll(parentDir, 0o700); err != nil {
		return "", fmt.Errorf("create output directory %s: %w", parentDir, err)
	}
	realParent, err := filepath.EvalSymlinks(parentDir)
	if err != nil {
		return "", fmt.Errorf("resolve output directory %s: %w", parentDir, err)
	}
	if !isWithinOrEqualRoot(realRoot, realParent) {
		return "", fmt.Errorf("output directory %q escapes %s", parentDir, envName)
	}

	if info, err := os.Lstat(localPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("output file %q is a symlink", localPath)
		}
		if info.IsDir() {
			return "", fmt.Errorf("output file %q is a directory", localPath)
		}
	} else if !os.IsNotExist(err) {
		return "", err
	}

	targetPath := filepath.Join(realParent, filepath.Base(localPath))
	if info, err := os.Lstat(targetPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("output file %q is a symlink", targetPath)
		}
		if info.IsDir() {
			return "", fmt.Errorf("output file %q is a directory", targetPath)
		}
	} else if !os.IsNotExist(err) {
		return "", err
	}

	tmpFile, err := os.CreateTemp(realParent, ".vk-stageout-*")
	if err != nil {
		return "", err
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		return "", err
	}
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		return "", err
	}
	if err := tmpFile.Close(); err != nil {
		return "", err
	}

	if info, err := os.Lstat(targetPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("output file %q is a symlink", targetPath)
		}
		if info.IsDir() {
			return "", fmt.Errorf("output file %q is a directory", targetPath)
		}
	} else if !os.IsNotExist(err) {
		return "", err
	}

	if err := os.Rename(tmpPath, targetPath); err != nil {
		return "", err
	}
	cleanupTmp = false
	return targetPath, nil
}

func isWithinOrEqualRoot(root, target string) bool {
	rel, err := filepath.Rel(filepath.Clean(root), filepath.Clean(target))
	if err != nil {
		return false
	}
	if rel == "." {
		return true
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)) && !filepath.IsAbs(rel)
}

func isStrictlyWithinRoot(root, target string) bool {
	rel, err := filepath.Rel(filepath.Clean(root), filepath.Clean(target))
	if err != nil {
		return false
	}
	if rel == "." || rel == ".." {
		return false
	}
	return !strings.HasPrefix(rel, ".."+string(os.PathSeparator)) && !filepath.IsAbs(rel)
}

func evalSymlinksExistingAncestor(p string) (string, error) {
	return evalSymlinksExistingAncestorDepth(filepath.Clean(p), 0)
}

func evalSymlinksExistingAncestorDepth(p string, depth int) (string, error) {
	if depth > 40 {
		return "", fmt.Errorf("too many symlink levels resolving %q", p)
	}
	resolved, err := filepath.EvalSymlinks(p)
	if err == nil {
		return filepath.Clean(resolved), nil
	}
	if !os.IsNotExist(err) {
		return "", err
	}

	var tail []string
	cur := p
	for {
		info, lerr := os.Lstat(cur)
		if lerr == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				linkTarget, rerr := os.Readlink(cur)
				if rerr != nil {
					return "", rerr
				}
				if !filepath.IsAbs(linkTarget) {
					linkTarget = filepath.Join(filepath.Dir(cur), linkTarget)
				}
				resolvedTarget, terr := evalSymlinksExistingAncestorDepth(filepath.Clean(linkTarget), depth+1)
				if terr != nil {
					return "", terr
				}
				for i := len(tail) - 1; i >= 0; i-- {
					resolvedTarget = filepath.Join(resolvedTarget, tail[i])
				}
				return filepath.Clean(resolvedTarget), nil
			}
			resolvedCur, eerr := filepath.EvalSymlinks(cur)
			if eerr != nil {
				return "", eerr
			}
			for i := len(tail) - 1; i >= 0; i-- {
				resolvedCur = filepath.Join(resolvedCur, tail[i])
			}
			return filepath.Clean(resolvedCur), nil
		}
		if !os.IsNotExist(lerr) {
			return "", lerr
		}

		parent := filepath.Dir(cur)
		if parent == cur {
			for i := len(tail) - 1; i >= 0; i-- {
				cur = filepath.Join(cur, tail[i])
			}
			return filepath.Clean(cur), nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

// createRemoteDir makes dir on the Perlmutter login nodes. Paths are shell
// quoted so callers can pass paths containing spaces.
func (p *NerscProvider) createRemoteDir(ctx context.Context, client jobClient, dir string) error {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return fmt.Errorf("remote directory is required")
	}
	command := "bash -c " + remoteShellQuote("mkdir -p -- "+remoteShellQuote(dir))
	if _, err := client.RunCommand(ctx, perlmutterMachine, command); err != nil {
		return fmt.Errorf("create remote directory %s: %w", dir, err)
	}
	return nil
}

func remoteShellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", `'"'"'`) + "'"
}

func podStatus(phase corev1.PodPhase, reason, message string) corev1.PodStatus {
	return corev1.PodStatus{
		Phase:   phase,
		Reason:  reason,
		Message: message,
	}
}
