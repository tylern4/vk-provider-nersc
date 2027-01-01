package scripts

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"vk-provider-nersc/pkg/iri"
)

const (
	// AnnotationIRIExecutionMode selects how PodToIRIJobSpec translates a Pod
	// into an IRI PSIJ JobSpec ("podman-hpc" or "native-container").
	AnnotationIRIExecutionMode = "nersc.iri/executionMode"

	// ExecutionModePodmanHPC runs podman-hpc (including srun MPI ranks and
	// multi-container sidecar pods) inside a /bin/bash -lc JobSpec payload.
	ExecutionModePodmanHPC = "podman-hpc"

	// ExecutionModeNativeContainer populates JobSpec.Container directly for
	// single-container pods.
	ExecutionModeNativeContainer = "native-container"
)

var slurmMemoryPattern = regexp.MustCompile(`^([0-9]+)\s*([A-Za-z]*)$`)

// PodToIRIJobSpec translates a Kubernetes Pod and its mapped volume paths into
// a strict IRI v2 PSIJ JobSpec.
func PodToIRIJobSpec(pod *corev1.Pod, volPaths map[string]string) (iri.JobSpec, error) {
	if err := validatePodForSlurmScript(pod); err != nil {
		return iri.JobSpec{}, err
	}

	opts, err := slurmOptionsFromPod(pod)
	if err != nil {
		return iri.JobSpec{}, err
	}

	mode := strings.ToLower(annotationValue(pod, AnnotationIRIExecutionMode))
	if mode == "" {
		mode = ExecutionModePodmanHPC
	}
	if mode != ExecutionModePodmanHPC && mode != ExecutionModeNativeContainer {
		return iri.JobSpec{}, fmt.Errorf("%s must be one of %q or %q, got %q",
			AnnotationIRIExecutionMode, ExecutionModePodmanHPC, ExecutionModeNativeContainer, mode)
	}

	if opts.NTasks > 0 && opts.TasksPerNode > 0 && opts.Nodes*opts.TasksPerNode != opts.NTasks {
		return iri.JobSpec{}, fmt.Errorf("inconsistent task counts: %s (%d) * %s (%d) != %s (%d)",
			annotationNodes, opts.Nodes, annotationTasksPerNode, opts.TasksPerNode, annotationNTasks, opts.NTasks)
	}

	memBytes, err := ParseSlurmMemoryBytes(opts.Mem)
	if err != nil {
		return iri.JobSpec{}, fmt.Errorf("invalid %s: %w", annotationMem, err)
	}
	durSeconds, err := ParseSlurmDurationSeconds(opts.Time)
	if err != nil {
		return iri.JobSpec{}, fmt.Errorf("invalid %s: %w", annotationTime, err)
	}

	stdoutPath := OutputPathForPod(pod)
	if strings.Contains(opts.WorkDir, "$") {
		return iri.JobSpec{}, fmt.Errorf("%s must be a concrete path without shell variables, got %q", annotationWorkDir, opts.WorkDir)
	}
	if strings.Contains(stdoutPath, "$") {
		return iri.JobSpec{}, fmt.Errorf("%s must resolve to a concrete path without shell variables, got %q", annotationOutput, stdoutPath)
	}

	resSpec := &iri.ResourceSpec{
		NodeCount:          opts.Nodes,
		CPUCoresPerProcess: opts.CPUsPerTask,
		ExclusiveNodeUse:   iri.BoolPtr(false),
		Memory:             memBytes,
	}
	if opts.NTasks > 0 {
		resSpec.ProcessCount = opts.NTasks
	}
	if opts.TasksPerNode > 0 {
		resSpec.ProcessesPerNode = opts.TasksPerNode
	} else if opts.NTasks == 0 {
		resSpec.ProcessesPerNode = 1
	}

	customAttrs := make(map[string]string)
	switch {
	case opts.GPUsPerTask > 0:
		resSpec.GPUCoresPerProcess = opts.GPUsPerTask
	case opts.GPUsPerNode > 0:
		ppn := max(opts.TasksPerNode, 1)
		if opts.TasksPerNode == 0 && opts.NTasks > 0 {
			if opts.NTasks%opts.Nodes == 0 {
				ppn = opts.NTasks / opts.Nodes
			} else {
				ppn = 0
			}
		}
		if ppn > 0 && opts.GPUsPerNode%ppn == 0 {
			resSpec.GPUCoresPerProcess = opts.GPUsPerNode / ppn
		} else {
			customAttrs["gpus-per-node"] = strconv.Itoa(opts.GPUsPerNode)
		}
	case opts.GPUs > 0:
		procs := effectiveProcesses(opts)
		if procs == 1 || opts.GPUs%procs == 0 {
			resSpec.GPUCoresPerProcess = opts.GPUs / procs
		} else {
			customAttrs["gpus"] = strconv.Itoa(opts.GPUs)
		}
	}

	queueName := "regular"
	if opts.QOS != "" {
		queueName = opts.QOS
		if opts.Partition != "" {
			customAttrs["partition"] = opts.Partition
		}
	} else if opts.Partition != "" {
		queueName = opts.Partition
	}
	if opts.Constraint != "" {
		customAttrs["constraint"] = opts.Constraint
	}

	jobAttrs := &iri.JobAttributes{
		Duration:  durSeconds,
		QueueName: queueName,
		Account:   opts.Account,
	}
	if len(customAttrs) > 0 {
		jobAttrs.CustomAttributes = customAttrs
	}

	spec := iri.JobSpec{
		Name:       strings.TrimSpace(opts.JobName),
		Directory:  opts.WorkDir,
		StdoutPath: stdoutPath,
		Resources:  resSpec,
		Attributes: jobAttrs,
	}

	switch mode {
	case ExecutionModePodmanHPC:
		if err := populatePodmanHPCJobSpec(&spec, pod, opts, volPaths); err != nil {
			return iri.JobSpec{}, err
		}
	case ExecutionModeNativeContainer:
		if err := populateNativeContainerJobSpec(&spec, pod, opts, volPaths); err != nil {
			return iri.JobSpec{}, err
		}
	}

	return spec, nil
}

func populatePodmanHPCJobSpec(spec *iri.JobSpec, pod *corev1.Pod, opts slurmOptions, volPaths map[string]string) error {
	for _, c := range pod.Spec.Containers {
		if strings.TrimSpace(c.Image) == "" {
			return fmt.Errorf("container %q image is required", c.Name)
		}
	}

	hasGPUs := opts.GPUs > 0 || opts.GPUsPerNode > 0 || opts.GPUsPerTask > 0

	var body string
	if len(pod.Spec.Containers) == 1 {
		c := pod.Spec.Containers[0]
		setup := buildVolumeSetup(c.VolumeMounts, volPaths)
		runCmd := renderLaunchCommand(opts, iriPodmanRunCommand(c, volPaths, false, hasGPUs))

		lines := []string{"set -euo pipefail"}
		if setup != "" {
			lines = append(lines, setup)
		}
		lines = append(lines, runCmd)
		body = strings.Join(lines, "\n")
	} else {
		if opts.Launcher != launcherNone {
			return fmt.Errorf("%s=%s is only supported for single-container pods", annotationLauncher, opts.Launcher)
		}
		mainContainer, sidecars, err := splitMainAndSidecarContainers(pod)
		if err != nil {
			return err
		}
		setup := buildVolumeSetupForPod(pod, volPaths)
		var sb strings.Builder
		sb.WriteString("set -euo pipefail\n")
		if setup != "" {
			sb.WriteString(setup)
			sb.WriteString("\n")
		}
		fmt.Fprintf(&sb, `POD_ID=$(podman-hpc pod create --name %s)
cleanup() {
  podman-hpc pod stop "$POD_ID" >/dev/null 2>&1 || true
  podman-hpc pod rm -f "$POD_ID" >/dev/null 2>&1 || true
}
trap cleanup EXIT
`, shellQuote(pod.Name+"-pod"))
		for _, sc := range sidecars {
			fmt.Fprintf(&sb, "%s &\n", iriPodmanRunCommand(sc, volPaths, true, hasGPUs))
		}
		sb.WriteString(iriPodmanRunCommand(mainContainer, volPaths, true, hasGPUs))
		body = sb.String()
	}

	spec.Executable = "/bin/bash"
	spec.Arguments = []string{"-lc", body}
	spec.Container = nil
	spec.Launcher = ""
	return nil
}

func iriPodmanRunCommand(c corev1.Container, volPaths map[string]string, inPod bool, hasGPUs bool) string {
	args := []string{"podman-hpc", "run", "--rm"}
	if inPod {
		args = append(args, "--pod", `"$POD_ID"`)
	}
	if hasGPUs {
		args = append(args, "--gpu")
	}
	if wd := strings.TrimSpace(c.WorkingDir); wd != "" {
		args = append(args, "--workdir", shellQuote(wd))
	}
	for _, env := range c.Env {
		if env.ValueFrom != nil || strings.TrimSpace(env.Name) == "" {
			continue
		}
		args = append(args, "--env", shellQuote(fmt.Sprintf("%s=%s", env.Name, env.Value)))
	}
	args = append(args, buildVolumeArgs(c.VolumeMounts, volPaths)...)
	args = append(args, shellQuote(strings.TrimSpace(c.Image)))
	args = append(args, shellQuoteAll(c.Command)...)
	args = append(args, shellQuoteAll(c.Args)...)
	return strings.Join(args, " ")
}

func populateNativeContainerJobSpec(spec *iri.JobSpec, pod *corev1.Pod, opts slurmOptions, volPaths map[string]string) error {
	if len(pod.Spec.Containers) != 1 {
		return fmt.Errorf("%s=%s is only supported for single-container pods (pod %s has %d containers)",
			AnnotationIRIExecutionMode, ExecutionModeNativeContainer, pod.Name, len(pod.Spec.Containers))
	}

	c := pod.Spec.Containers[0]
	image := strings.TrimSpace(c.Image)
	if image == "" {
		return fmt.Errorf("container %q image is required", c.Name)
	}

	var mounts []iri.VolumeMount
	for _, m := range c.VolumeMounts {
		hostPath, ok := volPaths[m.Name]
		if !ok || strings.TrimSpace(hostPath) == "" {
			continue
		}
		target := strings.TrimSpace(m.MountPath)
		if target == "" {
			return fmt.Errorf("volume mount %q in container %q has empty mountPath", m.Name, c.Name)
		}
		mounts = append(mounts, iri.VolumeMount{
			Source:   hostPath,
			Target:   target,
			ReadOnly: m.ReadOnly,
		})
	}

	spec.Container = &iri.ContainerSpec{
		Image:        image,
		VolumeMounts: mounts,
	}

	for _, env := range c.Env {
		if env.ValueFrom != nil || strings.TrimSpace(env.Name) == "" {
			continue
		}
		if spec.Environment == nil {
			spec.Environment = make(map[string]string)
		}
		spec.Environment[env.Name] = env.Value
	}

	argv := make([]string, 0, len(c.Command)+len(c.Args))
	argv = append(argv, c.Command...)
	argv = append(argv, c.Args...)

	if wd := strings.TrimSpace(c.WorkingDir); wd != "" {
		if len(argv) == 0 {
			return fmt.Errorf("container %q command or args are required when workingDir is set with %s=%s",
				c.Name, AnnotationIRIExecutionMode, ExecutionModeNativeContainer)
		}
		wrapped := fmt.Sprintf("cd %s && exec %s", shellQuote(wd), strings.Join(shellQuoteAll(argv), " "))
		spec.Executable = "/bin/sh"
		spec.Arguments = []string{"-c", wrapped}
	} else if len(argv) > 0 {
		if strings.TrimSpace(argv[0]) == "" {
			return fmt.Errorf("container %q executable must not be empty", c.Name)
		}
		spec.Executable = argv[0]
		if len(argv) > 1 {
			spec.Arguments = append([]string(nil), argv[1:]...)
		}
	}

	if setup := buildVolumeSetup(c.VolumeMounts, volPaths); setup != "" {
		spec.PreLaunch = setup
	}
	if opts.Launcher == launcherSrun {
		spec.Launcher = launcherSrun
	}
	return nil
}

func effectiveProcesses(opts slurmOptions) int {
	if opts.NTasks > 0 {
		return opts.NTasks
	}
	nodes := max(opts.Nodes, 1)
	if opts.TasksPerNode > 0 {
		return nodes * opts.TasksPerNode
	}
	return nodes
}

// ParseSlurmMemoryBytes converts a Slurm memory string (such as "4GB", "128G",
// "512Mi", "1024K", "2T", or bare integer MiB "4096") into bytes using binary
// powers of 1024. When mem is empty, it defaults to "4GB" (4294967296 bytes).
func ParseSlurmMemoryBytes(mem string) (int64, error) {
	mem = strings.TrimSpace(mem)
	if mem == "" {
		mem = "4GB"
	}
	matches := slurmMemoryPattern.FindStringSubmatch(mem)
	if len(matches) != 3 {
		return 0, fmt.Errorf("invalid memory specification %q", mem)
	}
	value, err := strconv.ParseInt(matches[1], 10, 64)
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("memory value in %q must be a positive integer", mem)
	}

	var multiplier int64
	switch strings.ToLower(matches[2]) {
	case "":
		multiplier = 1024 * 1024
	case "b":
		multiplier = 1
	case "k", "kb", "ki", "kib":
		multiplier = 1024
	case "m", "mb", "mi", "mib":
		multiplier = 1024 * 1024
	case "g", "gb", "gi", "gib":
		multiplier = 1024 * 1024 * 1024
	case "t", "tb", "ti", "tib":
		multiplier = 1024 * 1024 * 1024 * 1024
	default:
		return 0, fmt.Errorf("unsupported memory unit %q in %q", matches[2], mem)
	}

	if value > math.MaxInt64/multiplier {
		return 0, fmt.Errorf("memory specification %q overflows int64", mem)
	}
	return value * multiplier, nil
}

// ParseSlurmDurationSeconds parses a Slurm --time specification ("MM", "MM:SS",
// "HH:MM:SS", "D-HH", "D-HH:MM", or "D-HH:MM:SS") into whole seconds. When dur
// is empty, it defaults to "00:30:00" (1800 seconds).
func ParseSlurmDurationSeconds(dur string) (int64, error) {
	dur = strings.TrimSpace(dur)
	if dur == "" {
		dur = "00:30:00"
	}

	var total int64
	if strings.Contains(dur, "-") {
		daySplit := strings.Split(dur, "-")
		if len(daySplit) != 2 || daySplit[0] == "" || daySplit[1] == "" {
			return 0, fmt.Errorf("invalid Slurm time %q", dur)
		}
		days, err := parseNonNegativeInt64(daySplit[0])
		if err != nil {
			return 0, fmt.Errorf("invalid days in Slurm time %q", dur)
		}
		parts := strings.Split(daySplit[1], ":")
		switch len(parts) {
		case 1:
			hours, err := parseNonNegativeInt64(parts[0])
			if err != nil {
				return 0, fmt.Errorf("invalid hours in Slurm time %q", dur)
			}
			total = days*86400 + hours*3600
		case 2:
			hours, err := parseNonNegativeInt64(parts[0])
			if err != nil {
				return 0, fmt.Errorf("invalid hours in Slurm time %q", dur)
			}
			mins, err := parseBoundedInt64(parts[1], 59)
			if err != nil {
				return 0, fmt.Errorf("invalid minutes in Slurm time %q", dur)
			}
			total = days*86400 + hours*3600 + mins*60
		case 3:
			hours, err := parseNonNegativeInt64(parts[0])
			if err != nil {
				return 0, fmt.Errorf("invalid hours in Slurm time %q", dur)
			}
			mins, err := parseBoundedInt64(parts[1], 59)
			if err != nil {
				return 0, fmt.Errorf("invalid minutes in Slurm time %q", dur)
			}
			secs, err := parseBoundedInt64(parts[2], 59)
			if err != nil {
				return 0, fmt.Errorf("invalid seconds in Slurm time %q", dur)
			}
			total = days*86400 + hours*3600 + mins*60 + secs
		default:
			return 0, fmt.Errorf("invalid Slurm time %q", dur)
		}
	} else {
		parts := strings.Split(dur, ":")
		switch len(parts) {
		case 1:
			mins, err := parseNonNegativeInt64(parts[0])
			if err != nil {
				return 0, fmt.Errorf("invalid minutes in Slurm time %q", dur)
			}
			total = mins * 60
		case 2:
			mins, err := parseNonNegativeInt64(parts[0])
			if err != nil {
				return 0, fmt.Errorf("invalid minutes in Slurm time %q", dur)
			}
			secs, err := parseBoundedInt64(parts[1], 59)
			if err != nil {
				return 0, fmt.Errorf("invalid seconds in Slurm time %q", dur)
			}
			total = mins*60 + secs
		case 3:
			hours, err := parseNonNegativeInt64(parts[0])
			if err != nil {
				return 0, fmt.Errorf("invalid hours in Slurm time %q", dur)
			}
			mins, err := parseBoundedInt64(parts[1], 59)
			if err != nil {
				return 0, fmt.Errorf("invalid minutes in Slurm time %q", dur)
			}
			secs, err := parseBoundedInt64(parts[2], 59)
			if err != nil {
				return 0, fmt.Errorf("invalid seconds in Slurm time %q", dur)
			}
			total = hours*3600 + mins*60 + secs
		default:
			return 0, fmt.Errorf("invalid Slurm time %q", dur)
		}
	}

	if total < 1 {
		return 0, fmt.Errorf("Slurm time %q must be at least 1 second", dur)
	}
	return total, nil
}

func parseNonNegativeInt64(s string) (int64, error) {
	if s == "" {
		return 0, fmt.Errorf("empty integer")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("non-digit character")
		}
	}
	return strconv.ParseInt(s, 10, 64)
}

func parseBoundedInt64(s string, maxVal int64) (int64, error) {
	v, err := parseNonNegativeInt64(s)
	if err != nil || v > maxVal {
		return 0, fmt.Errorf("value out of range")
	}
	return v, nil
}
