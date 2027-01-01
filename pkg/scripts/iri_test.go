package scripts

import (
	"encoding/json"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var allowedJobSpecKeys = map[string]bool{
	"attributes":          true,
	"executable":          true,
	"container":           true,
	"arguments":           true,
	"directory":           true,
	"name":                true,
	"inherit_environment": true,
	"environment":         true,
	"stdin_path":          true,
	"stdout_path":         true,
	"stderr_path":         true,
	"resources":           true,
	"pre_launch":          true,
	"post_launch":         true,
	"launcher":            true,
}

func assertStrictOpenAPIJobSpecJSON(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal JobSpec JSON: %v", err)
	}
	for k, v := range decoded {
		if !allowedJobSpecKeys[k] {
			t.Fatalf("JobSpec JSON contains disallowed property %q (additionalProperties=false): %s", k, string(raw))
		}
		if s, ok := v.(string); ok && s == "" {
			t.Fatalf("JobSpec JSON contains empty string for minLength=1 field %q: %s", k, string(raw))
		}
	}
	return decoded
}

func TestPodToIRIJobSpecDefaultPodmanHPCSingleContainer(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "demo-job",
			Annotations: map[string]string{
				"nersc.slurm/workdir": "/pscratch/sd/a/alice/vk-provider-nersc/demo-job",
				"nersc.slurm/account": "m4321",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:       "main",
					Image:      "registry.nersc.gov/library/python:3.11",
					WorkingDir: "/workspace",
					Command:    []string{"python", "-c"},
					Args:       []string{"print('hello world')"},
					Env: []corev1.EnvVar{
						{Name: "OMP_NUM_THREADS", Value: "4"},
						{
							Name: "DOWNWARD_POD_NAME",
							ValueFrom: &corev1.EnvVarSource{
								FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
							},
						},
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "input", MountPath: "/mnt/in", ReadOnly: true},
						{Name: "output", MountPath: "/mnt/out", ReadOnly: false},
					},
				},
			},
		},
	}

	spec, err := PodToIRIJobSpec(pod, map[string]string{
		"input":  "/pscratch/sd/a/alice/vk-provider-nersc/demo-job/input",
		"output": "/pscratch/sd/a/alice/vk-provider-nersc/demo-job/output",
	})
	if err != nil {
		t.Fatalf("PodToIRIJobSpec failed: %v", err)
	}

	if spec.Name != "demo-job" {
		t.Fatalf("Name = %q, want demo-job", spec.Name)
	}
	if spec.Directory != "/pscratch/sd/a/alice/vk-provider-nersc/demo-job" {
		t.Fatalf("Directory = %q", spec.Directory)
	}
	if spec.StdoutPath != "/pscratch/sd/a/alice/vk-provider-nersc/demo-job/demo-job.out" {
		t.Fatalf("StdoutPath = %q", spec.StdoutPath)
	}
	if spec.StderrPath != "" {
		t.Fatalf("StderrPath = %q, want empty so stderr merges into stdout", spec.StderrPath)
	}
	if spec.Executable != "/bin/bash" || len(spec.Arguments) != 2 || spec.Arguments[0] != "-lc" {
		t.Fatalf("Executable/Arguments = (%q, %v)", spec.Executable, spec.Arguments)
	}
	if spec.Container != nil {
		t.Fatalf("Container = %+v, want nil in podman-hpc mode", spec.Container)
	}
	if spec.Launcher != "" {
		t.Fatalf("Launcher = %q, want empty in podman-hpc mode", spec.Launcher)
	}

	if spec.Resources == nil {
		t.Fatal("Resources is nil")
	}
	if spec.Resources.NodeCount != 1 || spec.Resources.ProcessesPerNode != 1 || spec.Resources.ProcessCount != 0 || spec.Resources.CPUCoresPerProcess != 1 {
		t.Fatalf("Resources = %+v", spec.Resources)
	}
	if spec.Resources.ExclusiveNodeUse == nil || *spec.Resources.ExclusiveNodeUse != false {
		t.Fatalf("ExclusiveNodeUse = %v, want explicit false", spec.Resources.ExclusiveNodeUse)
	}
	if spec.Resources.Memory != 4*1024*1024*1024 {
		t.Fatalf("Memory = %d, want 4294967296", spec.Resources.Memory)
	}

	if spec.Attributes == nil || spec.Attributes.Duration != 1800 || spec.Attributes.QueueName != "regular" || spec.Attributes.Account != "m4321" {
		t.Fatalf("Attributes = %+v", spec.Attributes)
	}

	body := spec.Arguments[1]
	wantFragments := []string{
		"set -euo pipefail",
		"mkdir -p -- '/pscratch/sd/a/alice/vk-provider-nersc/demo-job/input'",
		"mkdir -p -- '/pscratch/sd/a/alice/vk-provider-nersc/demo-job/output'",
		"podman-hpc run --rm --workdir '/workspace' --env 'OMP_NUM_THREADS=4'",
		"--volume '/pscratch/sd/a/alice/vk-provider-nersc/demo-job/input:/mnt/in:ro'",
		"--volume '/pscratch/sd/a/alice/vk-provider-nersc/demo-job/output:/mnt/out:rw'",
		`'registry.nersc.gov/library/python:3.11' 'python' '-c' 'print('"'"'hello world'"'"')'`,
	}
	for _, frag := range wantFragments {
		if !strings.Contains(body, frag) {
			t.Fatalf("bash body missing %q:\n%s", frag, body)
		}
	}
	if strings.Contains(body, "--gpu") {
		t.Fatalf("bash body should not include --gpu when no GPUs requested:\n%s", body)
	}
	if strings.Contains(body, "DOWNWARD_POD_NAME") {
		t.Fatalf("non-literal ValueFrom env var should be skipped:\n%s", body)
	}

	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatalf("json.Marshal(spec): %v", err)
	}
	assertStrictOpenAPIJobSpecJSON(t, raw)
}

func TestPodToIRIJobSpecGPUSrunMPIRanksDoesNotDoubleWrapLauncher(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "mpi-gpu",
			Annotations: map[string]string{
				"nersc.slurm/nodes":          "2",
				"nersc.slurm/ntasks":         "8",
				"nersc.slurm/tasks-per-node": "4",
				"nersc.slurm/cpus-per-task":  "32",
				"nersc.slurm/gpus-per-node":  "4",
				"nersc.slurm/gpus-per-task":  "1",
				"nersc.slurm/launcher":       "srun",
				"nersc.slurm/mem":            "128GB",
				"nersc.slurm/time":           "02:00:00",
				"nersc.slurm/qos":            "premium",
				"nersc.slurm/partition":      "regular",
				"nersc.slurm/constraint":     "gpu",
				"nersc.slurm/account":        "m1234",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:    "trainer",
					Image:   "nvcr.io/nvidia/pytorch:24.05-py3",
					Command: []string{"python", "train.py"},
				},
			},
		},
	}

	spec, err := PodToIRIJobSpec(pod, nil)
	if err != nil {
		t.Fatalf("PodToIRIJobSpec failed: %v", err)
	}

	if spec.Launcher != "" {
		t.Fatalf("spec.Launcher = %q, MUST be empty in podman-hpc mode to prevent nested srun srun", spec.Launcher)
	}
	if spec.Resources.NodeCount != 2 || spec.Resources.ProcessCount != 8 || spec.Resources.ProcessesPerNode != 4 {
		t.Fatalf("Resources counts = %+v", spec.Resources)
	}
	if spec.Resources.CPUCoresPerProcess != 32 || spec.Resources.GPUCoresPerProcess != 1 {
		t.Fatalf("Resources cores = %+v", spec.Resources)
	}
	if spec.Resources.Memory != 128*1024*1024*1024 {
		t.Fatalf("Memory = %d", spec.Resources.Memory)
	}
	if spec.Attributes.Duration != 7200 || spec.Attributes.QueueName != "premium" || spec.Attributes.Account != "m1234" {
		t.Fatalf("Attributes = %+v", spec.Attributes)
	}
	if spec.Attributes.CustomAttributes["partition"] != "regular" || spec.Attributes.CustomAttributes["constraint"] != "gpu" {
		t.Fatalf("CustomAttributes = %+v", spec.Attributes.CustomAttributes)
	}

	body := spec.Arguments[1]
	wantLaunch := "srun --ntasks=8 --ntasks-per-node=4 --cpus-per-task=32 --gpus-per-task=1 podman-hpc run --rm --gpu 'nvcr.io/nvidia/pytorch:24.05-py3' 'python' 'train.py'"
	if !strings.Contains(body, wantLaunch) {
		t.Fatalf("bash body missing expected srun + --gpu command:\ngot:\n%s\nwant fragment:\n%s", body, wantLaunch)
	}
}

func TestPodToIRIJobSpecGPUDivisibilityAndCustomAttributeFallbacks(t *testing.T) {
	// Case 1: gpus-per-node=4 with tasks-per-node=8 -> non-divisible -> CustomAttributes["gpus-per-node"] = "4".
	pod1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gpu-nondiv-node",
			Annotations: map[string]string{
				"nersc.slurm/nodes":          "2",
				"nersc.slurm/tasks-per-node": "8",
				"nersc.slurm/gpus-per-node":  "4",
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
	}
	spec1, err := PodToIRIJobSpec(pod1, nil)
	if err != nil {
		t.Fatalf("pod1 error: %v", err)
	}
	if spec1.Resources.GPUCoresPerProcess != 0 || spec1.Attributes.CustomAttributes["gpus-per-node"] != "4" {
		t.Fatalf("pod1 GPU mapping = (cores=%d, attrs=%v)", spec1.Resources.GPUCoresPerProcess, spec1.Attributes.CustomAttributes)
	}

	// Case 2: gpus=2 with ntasks=4 -> non-divisible -> CustomAttributes["gpus"] = "2".
	pod2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gpu-nondiv-total",
			Annotations: map[string]string{
				"nersc.slurm/ntasks": "4",
				"nersc.slurm/gpus":   "2",
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
	}
	spec2, err := PodToIRIJobSpec(pod2, nil)
	if err != nil {
		t.Fatalf("pod2 error: %v", err)
	}
	if spec2.Resources.GPUCoresPerProcess != 0 || spec2.Attributes.CustomAttributes["gpus"] != "2" {
		t.Fatalf("pod2 GPU mapping = (cores=%d, attrs=%v)", spec2.Resources.GPUCoresPerProcess, spec2.Attributes.CustomAttributes)
	}

	// Case 3: gpus=4 with ntasks=4 -> divisible -> GPUCoresPerProcess = 1.
	pod3 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gpu-div-total",
			Annotations: map[string]string{
				"nersc.slurm/ntasks": "4",
				"nersc.slurm/gpus":   "4",
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
	}
	spec3, err := PodToIRIJobSpec(pod3, nil)
	if err != nil {
		t.Fatalf("pod3 error: %v", err)
	}
	if spec3.Resources.GPUCoresPerProcess != 1 {
		t.Fatalf("pod3 GPUCoresPerProcess = %d, want 1", spec3.Resources.GPUCoresPerProcess)
	}
}

func TestPodToIRIJobSpecMultiContainerSidecarsInPodmanHPCMode(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sidecar-demo",
			Annotations: map[string]string{
				"nersc.vk/mainContainer": "worker",
				"nersc.slurm/gpus":       "1",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:         "metrics",
					Image:        "prom/exporter:v1",
					VolumeMounts: []corev1.VolumeMount{{Name: "shared", MountPath: "/shared", ReadOnly: true}},
				},
				{
					Name:         "worker",
					Image:        "worker:v1",
					Command:      []string{"./solve"},
					VolumeMounts: []corev1.VolumeMount{{Name: "shared", MountPath: "/shared", ReadOnly: false}},
				},
			},
		},
	}

	spec, err := PodToIRIJobSpec(pod, map[string]string{"shared": "/pscratch/sd/a/alice/shared"})
	if err != nil {
		t.Fatalf("PodToIRIJobSpec multi-container failed: %v", err)
	}
	body := spec.Arguments[1]
	wantFragments := []string{
		"mkdir -p -- '/pscratch/sd/a/alice/shared'",
		"POD_ID=$(podman-hpc pod create --name 'sidecar-demo-pod')",
		"trap cleanup EXIT",
		`podman-hpc run --rm --pod "$POD_ID" --gpu --volume '/pscratch/sd/a/alice/shared:/shared:ro' 'prom/exporter:v1' &`,
		`podman-hpc run --rm --pod "$POD_ID" --gpu --volume '/pscratch/sd/a/alice/shared:/shared:rw' 'worker:v1' './solve'`,
	}
	for _, frag := range wantFragments {
		if !strings.Contains(body, frag) {
			t.Fatalf("multi-container body missing %q:\n%s", frag, body)
		}
	}
	if strings.Index(body, `'prom/exporter:v1' &`) > strings.Index(body, `'worker:v1'`) {
		t.Fatalf("sidecar must start before main container:\n%s", body)
	}
}

func TestPodToIRIJobSpecNativeContainerModeAndExplicitReadOnlyFalse(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "native-demo",
			Annotations: map[string]string{
				"nersc.iri/executionMode": "native-container",
				"nersc.slurm/launcher":    "srun",
				"nersc.slurm/ntasks":      "4",
				"nersc.slurm/gpus":        "4",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:       "sim",
					Image:      "docker.io/library/ubuntu:24.04",
					WorkingDir: "/opt/sim",
					Command:    []string{"./simulate"},
					Args:       []string{"--steps", "100"},
					Env:        []corev1.EnvVar{{Name: "SIM_MODE", Value: "fast"}},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "cfg", MountPath: "/etc/sim", ReadOnly: true},
						{Name: "out", MountPath: "/var/out", ReadOnly: false},
					},
				},
			},
		},
	}

	spec, err := PodToIRIJobSpec(pod, map[string]string{
		"cfg": "/pscratch/sd/a/alice/cfg",
		"out": "/pscratch/sd/a/alice/out",
	})
	if err != nil {
		t.Fatalf("PodToIRIJobSpec(native-container) failed: %v", err)
	}

	if spec.Container == nil || spec.Container.Image != "docker.io/library/ubuntu:24.04" {
		t.Fatalf("Container = %+v", spec.Container)
	}
	if len(spec.Container.VolumeMounts) != 2 {
		t.Fatalf("VolumeMounts = %+v", spec.Container.VolumeMounts)
	}
	if spec.Launcher != "srun" {
		t.Fatalf("Launcher = %q, want srun in native-container mode", spec.Launcher)
	}
	if spec.Environment["SIM_MODE"] != "fast" {
		t.Fatalf("Environment = %+v", spec.Environment)
	}
	if spec.Executable != "/bin/sh" || len(spec.Arguments) != 2 || spec.Arguments[1] != "cd '/opt/sim' && exec './simulate' '--steps' '100'" {
		t.Fatalf("Executable/Arguments = (%q, %v)", spec.Executable, spec.Arguments)
	}
	if !strings.Contains(spec.PreLaunch, "mkdir -p -- '/pscratch/sd/a/alice/out'") {
		t.Fatalf("PreLaunch = %q", spec.PreLaunch)
	}

	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatalf("json.Marshal(spec): %v", err)
	}
	decoded := assertStrictOpenAPIJobSpecJSON(t, raw)
	containerMap := decoded["container"].(map[string]any)
	mounts := containerMap["volume_mounts"].([]any)
	rwMount := mounts[1].(map[string]any)
	roVal, hasReadOnly := rwMount["read_only"]
	if !hasReadOnly || roVal != false {
		t.Fatalf("VolumeMount JSON must serialize explicit \"read_only\": false, got: %s", string(raw))
	}

	// Direct Executable/Arguments without WorkingDir.
	pod.Spec.Containers[0].WorkingDir = ""
	specNoWD, err := PodToIRIJobSpec(pod, nil)
	if err != nil {
		t.Fatalf("PodToIRIJobSpec(native-container, no WorkingDir) failed: %v", err)
	}
	if specNoWD.Executable != "./simulate" || len(specNoWD.Arguments) != 2 || specNoWD.Arguments[0] != "--steps" {
		t.Fatalf("direct Executable/Arguments = (%q, %v)", specNoWD.Executable, specNoWD.Arguments)
	}
	if specNoWD.PreLaunch != "" {
		t.Fatalf("PreLaunch without volumes = %q, want empty", specNoWD.PreLaunch)
	}
}

func TestParseSlurmMemoryBytes(t *testing.T) {
	const (
		kiB = int64(1024)
		miB = 1024 * kiB
		giB = 1024 * miB
		tiB = 1024 * giB
	)

	cases := []struct {
		in      string
		want    int64
		wantErr bool
	}{
		{"", 4 * giB, false},
		{"4GB", 4 * giB, false},
		{"4G", 4 * giB, false},
		{"4Gi", 4 * giB, false},
		{"4GiB", 4 * giB, false},
		{"512M", 512 * miB, false},
		{"512MB", 512 * miB, false},
		{"512Mi", 512 * miB, false},
		{"4096", 4096 * miB, false},
		{"1024K", 1024 * kiB, false},
		{"1024KB", 1024 * kiB, false},
		{"1024Ki", 1024 * kiB, false},
		{"2T", 2 * tiB, false},
		{"2TB", 2 * tiB, false},
		{"2Ti", 2 * tiB, false},
		{"0", 0, true},
		{"0GB", 0, true},
		{"-4GB", 0, true},
		{"4PB", 0, true},
		{"9999999999T", 0, true},
	}

	for _, tc := range cases {
		got, err := ParseSlurmMemoryBytes(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("ParseSlurmMemoryBytes(%q) = %d, want error", tc.in, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("ParseSlurmMemoryBytes(%q) = (%d, %v), want %d", tc.in, got, err, tc.want)
		}
	}
}

func TestParseSlurmDurationSeconds(t *testing.T) {
	cases := []struct {
		in      string
		want    int64
		wantErr bool
	}{
		{"", 1800, false},
		{"30", 1800, false},
		{"05:30", 330, false},
		{"90:00", 5400, false},
		{"00:30:00", 1800, false},
		{"02:00:00", 7200, false},
		{"1-00", 86400, false},
		{"1-12:30", 131400, false},
		{"2-01:02:03", 176523, false},
		{"0", 0, true},
		{"00:00:00", 0, true},
		{"0-00:00:00", 0, true},
		{"00:60:00", 0, true},
		{"00:00:60", 0, true},
		{"1-2-3", 0, true},
		{"abc", 0, true},
	}

	for _, tc := range cases {
		got, err := ParseSlurmDurationSeconds(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("ParseSlurmDurationSeconds(%q) = %d, want error", tc.in, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("ParseSlurmDurationSeconds(%q) = (%d, %v), want %d", tc.in, got, err, tc.want)
		}
	}
}

func TestPodToIRIJobSpecValidationErrors(t *testing.T) {
	// 1. Unknown executionMode.
	badModePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "bad-mode",
			Annotations: map[string]string{"nersc.iri/executionMode": "docker"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
	}
	if _, err := PodToIRIJobSpec(badModePod, nil); err == nil || !strings.Contains(err.Error(), "nersc.iri/executionMode") {
		t.Fatalf("bad executionMode error = %v", err)
	}

	// 2. Multi-container pod with native-container mode.
	multiNative := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "multi-native",
			Annotations: map[string]string{"nersc.iri/executionMode": "native-container"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "c1", Image: "img1"},
				{Name: "c2", Image: "img2"},
			},
		},
	}
	if _, err := PodToIRIJobSpec(multiNative, nil); err == nil || !strings.Contains(err.Error(), "single-container") {
		t.Fatalf("multi-container native-container error = %v", err)
	}

	// 3. Inconsistent Nodes * TasksPerNode != NTasks.
	mismatchTasks := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "bad-tasks",
			Annotations: map[string]string{
				"nersc.slurm/nodes":          "2",
				"nersc.slurm/tasks-per-node": "4",
				"nersc.slurm/ntasks":         "6",
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
	}
	if _, err := PodToIRIJobSpec(mismatchTasks, nil); err == nil || !strings.Contains(err.Error(), "inconsistent task counts") {
		t.Fatalf("task mismatch error = %v", err)
	}

	// 4. Unexpanded $SCRATCH in workdir rejected.
	dollarWorkdir := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "dollar-wd",
			Annotations: map[string]string{"nersc.slurm/workdir": "$SCRATCH/job"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
	}
	if _, err := PodToIRIJobSpec(dollarWorkdir, nil); err == nil {
		t.Fatal("expected error for $SCRATCH in nersc.slurm/workdir")
	}

	// 5. Container image starting with "-" rejected across IRI and Slurm script builders.
	for _, badImg := range []string{"-v", "--privileged", "  --volume=/:/host:rw"} {
		badImgPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-image"},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: badImg}}},
		}
		if _, err := PodToIRIJobSpec(badImgPod, nil); err == nil || !strings.Contains(err.Error(), "must not start with '-'") {
			t.Fatalf("PodToIRIJobSpec(%q) error = %v, want leading-dash error", badImg, err)
		}
		if _, err := PodToSlurmPodmanWithVolumes(badImgPod, nil); err == nil || !strings.Contains(err.Error(), "must not start with '-'") {
			t.Fatalf("PodToSlurmPodmanWithVolumes(%q) error = %v, want leading-dash error", badImg, err)
		}
		multiBadImgPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-multi-image"},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "ubuntu:24.04"},
					{Name: "sidecar", Image: badImg},
				},
			},
		}
		if _, err := PodToSlurmPodmanMultiWithVolumes(multiBadImgPod, nil); err == nil || !strings.Contains(err.Error(), "must not start with '-'") {
			t.Fatalf("PodToSlurmPodmanMultiWithVolumes(%q) error = %v, want leading-dash error", badImg, err)
		}
	}
}
