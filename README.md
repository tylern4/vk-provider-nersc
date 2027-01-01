# Virtual Kubelet Provider for NERSC Perlmutter

This project implements a **Virtual Kubelet provider** that connects NERSC's **Perlmutter** supercomputer to a Kubernetes cluster using:

- [Virtual Kubelet](https://virtual-kubelet.io/)
- **NERSC IRI Facility API v2** (`https://api.iri.nersc.gov/api/v2`, default) with runtime-selectable **Superfacility API v1.2** (`https://api.nersc.gov/api/v1.2`) compatibility
- **Podman-HPC** (and optional PSIJ native container specs) for container execution on Perlmutter
- Slurm / PSIJ `JobSpec` job submission, monitoring, cancellation, and incremental log streaming
- Optional Globus **data staging** via direct Globus Auth and Transfer APIs (`globus.api/*`), plus single-file (`<= 5 MiB`) inline staging via IRI v2 (`transferMode=iri`)
- **Automatic Perlmutter scratch discovery** via IRI v2 `/storage/locations` and `/account/whoami`
- **PVC integration** and **StatefulSet-aware** scratch paths and per-replica staging

It allows Kubernetes workloads (Pods, Jobs, StatefulSets) to be scheduled onto Perlmutter compute nodes transparently.

---

## Architecture Overview

```mermaid
flowchart TD
    Pod["Kubernetes Pod on Virtual Kubelet (perlmutter-vk)"] --> Filter["Pod Credential Filter (nersc.iri/* or nersc.sf/*)"]
    Filter --> Selector["Runtime Backend Selector: nersc.vk/backend annotation -> NERSC_API_BACKEND env"]
    Selector -->|iri - default| IRIBackend["IRI API v2 Backend (pkg/iri + pkg/scripts)"]
    Selector -->|sfapi| SFBackend["Superfacility API v1.2 Backend (pkg/superfacility + pkg/scripts)"]
    Pod -->|transferMode=globus| Globus["Direct Globus Auth & Transfer API (pkg/globus)"]
    IRIBackend --> IRIEndpoints["https://api.iri.nersc.gov/api/v2\n- GET /compute/resources & POST /filesystem/resources\n- GET /storage/locations/{id} & GET /account/whoami\n- POST /compute/job/{id} (PSIJ JobSpec + Idempotency-Key)\n- GET /compute/status/{id}/{job_id} & DELETE /compute/cancel/{id}/{job_id}\n- POST /filesystem/{mkdir,upload,download,view,tail}/{id} -> GET /task/{task_id}"]
    SFBackend --> SFEndpoints["https://api.nersc.gov/api/v1.2\n- OIDC private_key_jwt or bearer_token\n- POST/GET/DELETE /compute/jobs/perlmutter\n- PUT/GET/POST /utilities/{upload,download,command}"]
```

---

## Features

- Submit Kubernetes Pods, Jobs, and StatefulSets to Perlmutter via **NERSC IRI Facility API v2** (PSIJ `JobSpec`) or **Superfacility API v1.2** (`sbatch`)
- Switch backends globally (`NERSC_API_BACKEND=iri|sfapi`) or per Pod (`nersc.vk/backend: "iri"|"sfapi"`)
- Authenticate IRI workloads with workload-namespaced static bearer token Secrets (`iri-bearer`)
- Automatically discover concrete Perlmutter scratch paths on `iri` via `/storage/locations` and `/account/whoami`
- Run single-node, rank-launched (`srun`), and multi-container sidecar (`podman-hpc pod`) workloads with Podman-HPC
- Stream job logs incrementally via IRI v2 `/filesystem/view` and `/filesystem/tail` async tasks
- Stage directory-scale datasets via direct Globus Auth & Transfer APIs (`transferMode=globus`) or small config/result files (`<= 5 MiB`) via IRI v2 filesystem endpoints (`transferMode=iri`)
- Deploy to development and production clusters with Helm and Helmfile

---

## Project Structure

```text
vk-provider-nersc/
├── cmd/vk-nersc/               # Main Virtual Kubelet provider entrypoint
├── pkg/provider/               # Provider lifecycle, staging, & dual-backend runtime
├── pkg/iri/                    # NERSC IRI Facility API v2 client & async task poller
├── pkg/superfacility/          # Legacy NERSC Superfacility API v1.2 client
├── pkg/globus/                 # Direct Globus Auth & Transfer API client
├── pkg/scripts/                # PSIJ JobSpec (IRI v2) & Slurm script (SFAPI) builders
├── chart/                      # Helm chart (values, dev & prod profiles, templates)
├── examples/                   # Example Kubernetes manifests, Airflow DAG, & smoke workflow
├── scripts/                    # Credential & readiness diagnostics (check_iri.py, check_sfapi.py)
├── docs/                       # Detailed operational & workload guides
├── .github/workflows/          # CI/CD pipeline
├── Dockerfile                  # Container build
├── Makefile                    # Build, test, & local run targets
├── helmfile.yaml               # Multi-environment Helmfile deployment
└── README.md                   # This file
```

---

## Build & Run Locally

```bash
make build
export NERSC_API_BACKEND=iri
export IRI_API_ENDPOINT=https://api.iri.nersc.gov/api/v2
export VK_NODE_NAME=perlmutter-vk
./bin/vk-nersc
```

Or use `make run` (which defaults to `NERSC_API_BACKEND=iri` and allows environment overrides such as `NERSC_API_BACKEND=sfapi make run`).

### Provider Environment Variables

| Environment Variable | Default | Description |
| --- | --- | --- |
| `NERSC_API_BACKEND` | `"iri"` (`"sfapi"` when only `SF_API_ENDPOINT` is set) | Default compute/filesystem backend (`"iri"` or `"sfapi"`). |
| `IRI_API_ENDPOINT` | `"https://api.iri.nersc.gov/api/v2"` | Base URL for the NERSC IRI Facility API v2. |
| `SF_API_ENDPOINT` | `"https://api.nersc.gov/api/v1.2"` | Base URL for the legacy NERSC Superfacility API v1.2. |
| `VK_NODE_NAME` | `"perlmutter-vk"` | Registered Kubernetes Virtual Kubelet node name. |
| `VK_KUBELET_LISTEN_ADDR` | `":10250"` | Kubelet HTTPS listen address for `kubectl logs` / metrics. |
| `IRI_SCRATCH_BASE` | Unset (auto-discovered) | Optional concrete Perlmutter scratch base override before `/storage/locations` and `/account/whoami` discovery. |
| `IRI_TRANSFER_LOCAL_ROOT` | Falls back to `SFAPI_TRANSFER_LOCAL_ROOT` | Provider-local directory root for single-file (`<= 5 MiB`) IRI filesystem staging (`transferMode=iri`). |
| `SFAPI_TRANSFER_LOCAL_ROOT` | Unset | Provider-local directory root for legacy SFAPI utilities file staging (`transferMode=sfapi`). |

---

## Build & Push Docker Image

```bash
docker build -t ghcr.io/dingp/vk-provider-nersc:latest .
docker push ghcr.io/dingp/vk-provider-nersc:latest
```

---

## Deploy with Helm

### Dev Deployment
```bash
helm install vk-nersc ./chart -f chart/values-dev.yaml
```

### Production Deployment
```bash
helm install vk-nersc ./chart -f chart/values-production.yaml
```

### Deploy Both Dev & Prod with Helmfile
```bash
helmfile apply
```

---

## Workload Authentication & Backend Selection

The provider does not hold global NERSC credentials. Every workload references a Kubernetes `Secret` in its own namespace.

### 1. NERSC IRI Facility API v2 (`iri`, default)

IRI API v2 authenticates requests with a static bearer token (`Authorization: Bearer <token>`). Verify your token and IRI resource discovery before submitting workloads using the zero-dependency diagnostic script:

```bash
python3 scripts/check_iri.py --token-file ~/.ssh/nersc-token
```

Create a Secret in the workload namespace:

```bash
kubectl create secret generic iri-bearer \
  --from-file=bearer_token="$HOME/.ssh/nersc-token"
```

(Or from an environment variable: `kubectl create secret generic iri-bearer --from-literal=bearer_token="$IRI_API_TOKEN"`.)

Reference the Secret on your Pod, Job, or StatefulSet template:

```yaml
metadata:
  annotations:
    nersc.iri/credentialSecretName: "iri-bearer"
```

When `nersc.iri/credentialSecretKey` (or `nersc.iri/tokenSecretKey`) is omitted, the `iri` backend reads `bearer_token`, `iri_token`, or `token`. Both `nersc.iri/*` and legacy `nersc.sf/*` credential annotations are accepted. Rotate the Secret before the bearer token expires.

### 2. Legacy Superfacility API v1.2 (`sfapi`, runtime-selectable)

To run a Pod against the Superfacility API instead of IRI v2, either start the provider with `NERSC_API_BACKEND=sfapi` (`apiBackend: "sfapi"` in Helm) or annotate individual Pods with `nersc.vk/backend: "sfapi"`:

```bash
# Option A: SFAPI OIDC private_key_jwt client credentials (exchanged in memory)
kubectl create secret generic sfapi-client \
  --from-file=sf_api.json=./sf_api.json

# Option B: Existing SFAPI bearer token
kubectl create secret generic sfapi-bearer \
  --from-literal=bearer_token="$SFAPI_BEARER_TOKEN"
```

```yaml
metadata:
  annotations:
    nersc.vk/backend: "sfapi"
    nersc.sf/credentialSecretName: "sfapi-client"
```

On the `sfapi` backend, `nersc.sf/credentialSecretKey` defaults to `sf_api.json` (also supporting separate `client_id`/`jwk` keys or `bearer_token`). You can verify `sf_api.json` locally with `python3 scripts/check_sfapi.py`.

To import tokens already generated by the Globus CLI (`~/.globus/cli/storage.db`) and NERSC tooling (`~/.ssh/nersc-token`), see [Using local Globus CLI and NERSC tokens](docs/local-credentials.md).

---

## Backend, Execution, & Slurm Annotations

### Runtime & IRI Annotations

| Annotation | Values / Default | Description |
| --- | --- | --- |
| `nersc.vk/backend` | `"iri"` \| `"sfapi"` | Optional per-Pod backend override; defaults to `NERSC_API_BACKEND` (`"iri"`). |
| `nersc.vk/mainContainer` | First container name | Main container in multi-container sidecar Pods. |
| `nersc.iri/credentialSecretName` | Secret name | Workload Secret holding the IRI bearer token (aliases: `nersc.iri/tokenSecretName`, `nersc.sf/credentialSecretName`). |
| `nersc.iri/credentialSecretKey` | `bearer_token` (`iri_token`, `token`) | Optional explicit data key in the credential Secret (alias: `nersc.iri/tokenSecretKey`). |
| `nersc.iri/computeResource` | `"jobs"` | Optional IRI compute resource name or UUID (`"perlmutter"` aliases to `"jobs"`). |
| `nersc.iri/filesystemResource` | Path-inferred (`"scratch"`) | Optional IRI filesystem resource name or UUID (`"scratch"`, `"cfs"`, `"common"`, `"homes"`, `"dtns"`). |
| `nersc.iri/executionMode` | `"podman-hpc"` \| `"native-container"` | `"podman-hpc"` (default) launches `podman-hpc` / `srun` / `podman-hpc pod` via `/bin/bash -lc` in PSIJ `JobSpec` for full Slurm parity; `"native-container"` populates `JobSpec.Container` for single-container Pods. |

### Automatic Scratch Path Discovery (`iri` backend)

PSIJ `JobSpec` working directories and stdout paths require concrete absolute filesystem paths (shell variables like `$SCRATCH` are not expanded by `slurmstepd`). On the `iri` backend:

1. If `nersc.iri/scratchBase` (or `IRI_SCRATCH_BASE`) is a concrete absolute path, the provider uses it directly.
2. Otherwise, when external data staging does not require an explicit path, the provider resolves the user's Perlmutter scratch path per token via `GET /storage/locations/{scratch_id}?logicalpath=scratch`, falling back to `GET /account/whoami` (`/pscratch/sd/<u[0]>/<username>`).
3. Before calling `POST /compute/job/{jobs_id}`, the provider creates the job's scratch directory via `POST /filesystem/mkdir/{scratch_id}` (`{"parent": true}`).

### Slurm Resource Annotations

By default, each Pod is submitted as a conservative single-node job (`1` node, `1` CPU per task, `4GB` memory, `00:30:00` walltime). Both the `iri` backend (PSIJ `JobSpec` `ResourceSpecV1`, `JobAttributes`, and `custom_attributes`) and the `sfapi` backend (`#SBATCH` directives) consume the same `nersc.slurm/*` annotations:

```yaml
metadata:
  annotations:
    nersc.slurm/account: "m1234"
    nersc.slurm/nodes: "4"
    nersc.slurm/ntasks: "16"
    nersc.slurm/tasks-per-node: "4"
    nersc.slurm/cpus-per-task: "16"
    nersc.slurm/gpus-per-node: "4"
    nersc.slurm/gpus-per-task: "1"
    nersc.slurm/launcher: "srun"
    nersc.slurm/mem: "128GB"
    nersc.slurm/time: "02:00:00"
    nersc.slurm/qos: "debug"
    nersc.slurm/constraint: "gpu"
```

| Annotation | Description |
| --- | --- |
| `nersc.slurm/nodes` | Node count (`--nodes` / PSIJ `node_count`); defaults to `1`. |
| `nersc.slurm/ntasks` | Total tasks (`--ntasks` / PSIJ `process_count`); omitted by default. |
| `nersc.slurm/tasks-per-node` | Tasks per node (`--ntasks-per-node` / PSIJ `processes_per_node`); omitted by default. |
| `nersc.slurm/cpus-per-task` | CPUs per task (`--cpus-per-task` / PSIJ `cpu_cores_per_process`); defaults to `1`. |
| `nersc.slurm/gpus` | Total GPUs (`--gpus`); mutually exclusive with `gpus-per-node`. |
| `nersc.slurm/gpus-per-node` | GPUs per node (`--gpus-per-node`); mutually exclusive with `gpus`. |
| `nersc.slurm/gpus-per-task` | `srun --gpus-per-task` (PSIJ `gpu_cores_per_process`); requires `nersc.slurm/launcher: "srun"`. |
| `nersc.slurm/launcher` | Rank launcher for the container command. Set `srun` for rank-launched MPI/GPU pods; defaults to `none`. |
| `nersc.slurm/mem` | Memory allocation (`--mem` / PSIJ `memory` in bytes); defaults to `4GB`. |
| `nersc.slurm/time` | Walltime (`--time` / PSIJ `duration` in seconds); defaults to `00:30:00`. |
| `nersc.slurm/partition` | Queue/partition (`--partition`); omitted by default. Prefer `nersc.slurm/qos` and `nersc.slurm/constraint` on Perlmutter. |
| `nersc.slurm/qos` | Slurm QOS (`--qos` / PSIJ `queue_name`); omitted by default. |
| `nersc.slurm/constraint` | Node feature constraint (`--constraint` / PSIJ `custom_attributes["constraint"]`, e.g. `cpu` or `gpu`). |
| `nersc.slurm/account` | NERSC project/account (`--account` / PSIJ `account`). |
| `nersc.slurm/workdir` | Job working directory (`--chdir` / PSIJ `directory`); defaults to the Pod's resolved scratch directory and is pre-created via `mkdir` before submission. |
| `nersc.slurm/output` | Output filename (`--output` / PSIJ `stdout_path`); defaults to `<pod name>.out` inside the work directory. Slurm `%` patterns such as `%x-%j.out` are rejected so log streaming can locate the file deterministically. |

Invalid annotation values fail Pod submission before any remote job is created.

### Example: 2 GPU Nodes, 8 GPU Ranks

Create the per-workload IRI bearer token Secret, then submit a Kubernetes `Job` targeting the virtual Perlmutter node:

```bash
kubectl create secret generic iri-bearer \
  --from-file=bearer_token="$HOME/.ssh/nersc-token"
```

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: perlmutter-gpu-ranks
spec:
  template:
    metadata:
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
        nersc.slurm/time: "00:30:00"
        nersc.slurm/qos: "debug"
        nersc.slurm/constraint: "gpu"
    spec:
      nodeSelector:
        kubernetes.io/hostname: perlmutter-vk
      restartPolicy: Never
      containers:
      - name: ranks
        image: registry.example.com/cuda-runtime:latest
        command: ["bash", "-lc"]
        args:
        - |
          echo "rank=${SLURM_PROCID} local_rank=${SLURM_LOCALID} cuda_visible_devices=${CUDA_VISIBLE_DEVICES}"
          nvidia-smi --query-gpu=index,uuid,name --format=csv,noheader
        resources:
          requests:
            cpu: "16"
            memory: "8Gi"
  backoffLimit: 0
```

Apply it with:

```bash
kubectl apply -f perlmutter-gpu-ranks.yaml
```

Behind the scenes:

```text
kubectl apply
     |
     v
Kubernetes API server -> Job controller creates Pod
     |
     v
Scheduler binds Pod to virtual node: perlmutter-vk
     |
     v
Virtual Kubelet calls NERSC provider CreatePod
     |
     +--> read workload Secret: nersc.iri/credentialSecretName
     |
     +--> resolve concrete scratch path (/storage/locations or /account/whoami)
     |    & pre-create workdir via POST /filesystem/mkdir/{scratch_id}
     |
     +--> build PSIJ JobSpec (srun --ntasks=8 --ntasks-per-node=4
     |    --cpus-per-task=16 --gpus-per-task=1 podman-hpc run ...)
     |
     v
IRI API v2 POST /compute/job/{jobs_id} (with Idempotency-Key)
     |
     v
Perlmutter Slurm allocation (2 GPU nodes, 8 ranks, 1 GPU/rank)
     |
     v
Provider polls GET /compute/status/{jobs_id}/{job_id}
& streams logs via POST /filesystem/{view,tail}/{scratch_id}
```

---

## Sidecar Containers

Multi-container Pods run as one Perlmutter job and one `podman-hpc pod` on the allocated compute node. The main container is the first container by default; set `nersc.vk/mainContainer` to choose a different one. Other containers run as sidecars started before the main container and cleaned up when the main container exits.

Do not set `nersc.slurm/launcher: "srun"` for sidecar Pods. The rank launcher is for replicated single-container workloads, not supporting services.

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: compute-with-sidecar
  annotations:
    nersc.slurm/account: "m1234"
    nersc.iri/credentialSecretName: "iri-bearer"
    nersc.vk/mainContainer: "worker"
    nersc.slurm/nodes: "1"
    nersc.slurm/time: "00:30:00"
spec:
  nodeSelector:
    kubernetes.io/hostname: perlmutter-vk
  containers:
  - name: sidecar
    image: registry.example.com/cache-sidecar:latest
    command: ["bash", "-lc"]
    args: ["python -m http.server 9000 --directory /scratch/cache"]
  - name: worker
    image: registry.example.com/worker:latest
    command: ["bash", "-lc"]
    args: ["curl -fsS http://127.0.0.1:9000/input.dat >/tmp/input.dat && python worker.py"]
```

---

## StatefulSet Usage

StatefulSets are supported with **stable per-ordinal scratch paths** and **per-replica data staging**.

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: hpc-stateful
spec:
  serviceName: "hpc-stateful"
  replicas: 3
  selector:
    matchLabels:
      app: hpc-stateful
  template:
    metadata:
      labels:
        app: hpc-stateful
      annotations:
        nersc.slurm/account: "m1234"
        nersc.iri/credentialSecretName: "iri-bearer"
        nersc.iri/scratchBase: "/pscratch/sd/a/alice/vk-provider-nersc"
        globus.api/inputSource: "globus://source-collection-id/path/to/data"
        globus.api/outputDest: "globus://destination-collection-id/path/to/output"
        globus.api/credentialSecretName: "globus-client"
        globus.api/stagingCollectionID: "nersc-collection-id"
        nersc.iri/stageOut: "true"
    spec:
      nodeSelector:
        kubernetes.io/hostname: perlmutter-vk
      containers:
      - name: compute
        image: registry.example.com/compute:latest
        command: ["python"]
        args: ["compute.py"]
        volumeMounts:
        - name: data
          mountPath: /mnt/data
      volumes:
      - name: data
        persistentVolumeClaim:
          claimName: hpc-data-pvc
```

---

## PVC Integration & Optional Data Staging

By default, workloads run directly against their Perlmutter scratch paths and no data transfer is started. Add Pod annotations to opt into stage-in and/or stage-out.

### Mode 1: Direct Globus Transfer API (`transferMode: "globus"`, default)

`globus` mode uses Globus Auth and the Globus Transfer API directly and is recommended for directory-scale or multi-file transfers of any size:

```yaml
metadata:
  annotations:
    nersc.iri/credentialSecretName: "iri-bearer"
    nersc.iri/transferMode: "globus"
    nersc.iri/scratchBase: "/pscratch/sd/a/alice/vk-provider-nersc"
    globus.api/inputSource: "globus://source-collection-id/path/to/input"
    globus.api/outputDest: "globus://destination-collection-id/path/to/output"
    nersc.iri/stageOut: "true"
    globus.api/credentialSecretName: "globus-client"
    globus.api/stagingCollectionID: "nersc-collection-id"
```

Virtual Kubelet will:
1. Stage input data from `globus.api/inputSource` to the concrete Perlmutter scratch volume path before job submission.
2. Mount scratch paths in the container via `--volume`.
3. Start output staging to `globus.api/outputDest` after the compute job succeeds when `nersc.iri/stageOut` is `"true"`.
4. Keep the Pod in `Running` (`StageOutRunning`) until the Globus transfer completes.

Globus URIs use collection UUIDs (`globus://<collection-uuid>/<collection-relative-path>`). See [Globus staging](docs/globus-staging.md) for `globus.api/credentialSecretName` formats (`bearer_token`, `refresh_token`, or `client_id`/`client_secret`) and GCS v5 dependent scopes.

### Mode 2: IRI v2 Inline Filesystem Staging (`transferMode: "iri"`)

For small single-file inputs and outputs (`<= 5 MiB`), set `nersc.iri/transferMode: "iri"`. The provider stages individual files between `IRI_TRANSFER_LOCAL_ROOT` (Helm `iriTransferLocalRoot`) and Perlmutter via IRI API v2 `POST /filesystem/{mkdir,upload,download}/{fs_id}` and async task polling:

```yaml
metadata:
  annotations:
    nersc.iri/credentialSecretName: "iri-bearer"
    nersc.iri/transferMode: "iri"
    nersc.iri/scratchBase: "/pscratch/sd/a/alice/vk-provider-nersc"
    nersc.iri/inputSource: "inputs/config.json"
    nersc.iri/outputDest: "outputs/result.json"
    nersc.iri/stageOut: "true"
```

> **Legacy `sfapi` compatibility:** On the `iri` backend, `transferMode: "sfapi"` automatically uses the same IRI v2 filesystem upload/download flow (`<= 5 MiB`, falling back to `SFAPI_TRANSFER_LOCAL_ROOT` if `IRI_TRANSFER_LOCAL_ROOT` is unset). On the `sfapi` backend (`nersc.vk/backend: "sfapi"` or `NERSC_API_BACKEND=sfapi`), `transferMode: "sfapi"` uses Superfacility `/utilities/{upload,download}` under `SFAPI_TRANSFER_LOCAL_ROOT`.

### Staging Annotations Reference

Both `nersc.iri/*` and legacy `nersc.sf/*` prefixes are accepted for all NERSC staging annotations:

| Annotation | Required | Description |
| --- | --- | --- |
| `nersc.iri/credentialSecretName` | Yes | Workload Secret containing the NERSC IRI bearer token (or SFAPI credentials when using `sfapi`). |
| `nersc.iri/credentialSecretKey` | No | Secret key holding the credential; defaults to `bearer_token` / `iri_token` / `token` on `iri` (or `sf_api.json` / `bearer_token` on `sfapi`). |
| `nersc.iri/transferMode` | No | `globus` (default), `iri` (`<= 5 MiB` single-file IRI staging), or `sfapi`. |
| `nersc.iri/scratchBase` | Required when staging is enabled | Concrete absolute NERSC scratch path (e.g. `/pscratch/sd/a/alice/vk-provider-nersc`). Auto-discovered on `iri` when staging is disabled. |
| `nersc.iri/inputSource` | No | Provider-local input file under `IRI_TRANSFER_LOCAL_ROOT` in `iri` mode (or `SFAPI_TRANSFER_LOCAL_ROOT` in `sfapi` mode). |
| `nersc.iri/outputDest` | Required for `iri`/`sfapi` stage-out | Provider-local destination file under `IRI_TRANSFER_LOCAL_ROOT` (or `SFAPI_TRANSFER_LOCAL_ROOT`). |
| `nersc.iri/stageOut` | No | Set to `"true"` to enable output staging after job completion. |
| `nersc.iri/inputVolume` | With multiple volumes | Volume name whose scratch path receives staged input. |
| `nersc.iri/outputVolume` | With multiple volumes | Volume name whose scratch path supplies staged output. |
| `nersc.iri/stageVolume` | No | Shared fallback volume name for both input and output staging. |
| `globus.api/credentialSecretName` | Required for Globus staging | Workload Secret containing Globus client credentials, a bearer token, or a refresh token. |
| `globus.api/credentialSecretKey` | No | Secret key holding Globus JSON (`globus.json` when present; otherwise separate `client_id`, `client_secret`, `bearer_token`, `refresh_token` keys). |
| `globus.api/inputSource` | No | `globus://<collection-uuid>/<collection-relative-path>` source for stage-in. |
| `globus.api/outputDest` | Required for Globus stage-out | `globus://<collection-uuid>/<collection-relative-path>` destination. |
| `globus.api/stagingCollectionID` | Required for Globus staging | Globus collection UUID exposing `nersc.iri/scratchBase`. |
| `globus.api/scope` | No | Globus Auth scope; defaults to Transfer `all` scope. Set dependent `data_access` scopes when required by GCS v5 mapped collections. |

Current staging annotations are read from the Pod template. PVCs are supported as Kubernetes volumes, but annotations on PVC objects themselves are not read directly unless copied onto the Pod template.

---

## Examples & Diagnostic Scripts

See [`examples/`](examples/) and [`scripts/`](scripts/) for:

- `scripts/check_iri.py` — zero-dependency Python 3 readiness check for IRI API v2 (`/compute/resources`, `/filesystem/resources`, `/account/whoami`, `/account/projects`)
- `scripts/check_sfapi.py` — Superfacility API `sf_api.json` credential verification script
- `examples/iri-bearer-token-secret.yaml` — per-workload NERSC IRI bearer token Secret
- `examples/sfapi-client-secret.yaml` — legacy Superfacility OIDC client credential Secret
- `examples/sfapi-bearer-token-secret.yaml` — legacy Superfacility bearer token Secret
- `examples/run-local-globus-workflow.sh` — end-to-end Globus stage-in + Perlmutter smoke test supporting both `NERSC_API_BACKEND=iri` and `NERSC_API_BACKEND=sfapi`
- `examples/globus-client-secret.yaml` — Globus confidential-client Secret
- `examples/globus-bearer-token-secret.yaml` — Globus Transfer API bearer token Secret
- `examples/globus-refresh-token-secret.yaml` — Globus refresh token + confidential-client Secret
- `examples/pod-simple.yaml` — basic single-container Pod
- `examples/pod-multi.yaml` — multi-container sidecar Pod
- `examples/pod-pvc.yaml` — PVC-backed Pod with Globus stage-in/out
- `examples/statefulset.yaml` — HPC StatefulSet with per-replica scratch & staging
- `examples/job.yaml` — Kubernetes batch Job
- `examples/airflow_perlmutter_validation_dag.py` — Apache Airflow `KubernetesPodOperator` validation DAG
- `examples/deploy.yaml` — standalone Virtual Kubelet Deployment manifest without Helm

---

## CI/CD

The `.github/workflows/ci.yml` pipeline:
- Builds Go binary
- Builds & pushes Docker image
- Packages Helm chart
- Optionally publishes Helm chart to GitHub Pages

---

## License

MIT
