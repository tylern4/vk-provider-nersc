# Using PVCs with VK Provider

## Overview
PersistentVolumeClaims (PVCs) allow Kubernetes workloads to request persistent volume mounts.
Virtual Kubelet maps PVC-backed volumes to Perlmutter scratch space. Optional data stage-in and stage-out (via direct Globus Transfer API or single-file `<= 5 MiB` IRI v2 filesystem transfers) is configured through Pod annotations.

## Example
```yaml
apiVersion: v1
kind: Pod
metadata:
  name: pvc-test-pod
  annotations:
    nersc.slurm/account: "m1234"
    nersc.iri/credentialSecretName: "iri-bearer"
    nersc.iri/scratchBase: "/pscratch/sd/a/alice/vk-provider-nersc"
    globus.api/inputSource: "globus://source-collection-id/path/to/input"
    nersc.iri/inputVolume: "data"
    globus.api/credentialSecretName: "globus-client"
    globus.api/stagingCollectionID: "nersc-collection-id"
spec:
  nodeSelector:
    kubernetes.io/hostname: perlmutter-vk
  volumes:
  - name: data
    persistentVolumeClaim:
      claimName: hpc-data-pvc
  containers:
  - name: analysis
    image: registry.example.com/analysis:latest
    volumeMounts:
    - name: data
      mountPath: /mnt/data
```

## Behavior
- Without staging annotations, Virtual Kubelet mounts scratch-backed volumes (discovering the user's Perlmutter scratch directory automatically on the `iri` backend when `nersc.iri/scratchBase` is unset) and performs no external transfers.
- With `globus.api/inputSource`, Virtual Kubelet stages data to the concrete `nersc.iri/scratchBase` workload volume path via Globus before job submission.
- With `nersc.iri/stageOut: "true"` and `globus.api/outputDest`, Virtual Kubelet stages output via Globus after successful job completion.
- Legacy `nersc.sf/*` staging annotations remain accepted as aliases on both `iri` and `sfapi` backends.
- Annotations placed on PVC objects themselves are not read directly by the provider; set staging annotations on the Pod template.
