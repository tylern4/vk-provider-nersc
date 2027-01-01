# Running MPI Workloads on Perlmutter via Virtual Kubelet

## Overview
MPI and distributed GPU workloads require multiple ranks communicating across Perlmutter's Slingshot interconnect.
On Perlmutter, ranks are launched via Slurm's `srun`.

With the Virtual Kubelet provider, you can:
- Schedule multi-node MPI/GPU workloads from Kubernetes
- Translate the Pod into an IRI API v2 PSIJ `JobSpec` (default `iri` backend) or a Slurm batch script (`sfapi` backend)
- Run containers with `podman-hpc` inside the Perlmutter Slurm allocation
- Use `nersc.slurm/launcher: "srun"` to launch one container rank per Slurm task

## Example Pod Spec: 2 GPU Nodes, 8 Ranks
```yaml
apiVersion: v1
kind: Pod
metadata:
  name: gpu-rank-test
  annotations:
    nersc.slurm/account: "m1234"
    nersc.iri/credentialSecretName: "iri-bearer"
    nersc.slurm/nodes: "2"
    nersc.slurm/ntasks: "8"
    nersc.slurm/tasks-per-node: "4"
    nersc.slurm/cpus-per-task: "16"
    nersc.slurm/gpus-per-node: "4"
    nersc.slurm/gpus-per-task: "1"
    nersc.slurm/launcher: "srun"
    nersc.slurm/mem: "128GB"
    nersc.slurm/time: "02:00:00"
    nersc.slurm/qos: "debug"
    nersc.slurm/constraint: "gpu"
spec:
  nodeSelector:
    kubernetes.io/hostname: perlmutter-vk
  containers:
  - name: ranks
    image: registry.example.com/cuda-mpi:latest
    command: ["bash", "-lc"]
    args:
    - |
      echo "rank=${SLURM_PROCID} local_rank=${SLURM_LOCALID} cuda_visible_devices=${CUDA_VISIBLE_DEVICES}"
      nvidia-smi --query-gpu=index,uuid,name --format=csv,noheader
    resources:
      requests:
        cpu: "16"
        memory: "8Gi"
```

On both the `iri` backend (default `nersc.iri/executionMode: "podman-hpc"` inside PSIJ `JobSpec`) and the `sfapi` backend, the provider executes a rank launcher inside the allocation equivalent to:

```bash
srun --ntasks=8 --ntasks-per-node=4 --cpus-per-task=16 --gpus-per-task=1 podman-hpc run --rm ...
```

## Notes
- Ensure your container image has MPI libraries compatible with Perlmutter (`podman-hpc --mpi` flags can be added where required by your image).
- Use `nersc.slurm/launcher: "srun"` for Slurm-managed ranks (`nersc.iri/executionMode: "native-container"` is for single-container non-`srun` jobs only).
- Keep the Pod command as the per-rank payload; the provider adds `srun` and `podman-hpc run`.
- Slurm topology and walltime are controlled by `nersc.slurm/*` Pod annotations (`nodes`, `ntasks`, `tasks-per-node`, `cpus-per-task`, `gpus*`, `mem`, `time`, `qos`, `constraint`, `account`).
- Kubernetes resource requests do not replace `nersc.slurm/*` annotations for multi-node MPI layout.
