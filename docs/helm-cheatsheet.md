# Helm Deployment Cheatsheet

## Install VK Provider (Dev)
```bash
helm install vk-nersc ./chart -f chart/values-dev.yaml
```

## Install VK Provider (Prod)
```bash
helm install vk-nersc ./chart -f chart/values-production.yaml
```

## Backend Configuration Values

By default, the Helm chart configures the provider to use the **NERSC IRI Facility API v2** (`apiBackend: "iri"`, `iriApiEndpoint: "https://api.iri.nersc.gov/api/v2"`), while keeping `sfApiEndpoint: "https://api.nersc.gov/api/v1.2"` available for per-Pod `nersc.vk/backend: "sfapi"` selection or `--set apiBackend=sfapi`:

```bash
# Default IRI v2 backend with an optional default scratch base override
helm upgrade --install vk-nersc ./chart \
  --set apiBackend=iri \
  --set iriScratchBase=/pscratch/sd/a/alice/vk-provider-nersc

# Legacy Superfacility API v1.2 default backend
helm upgrade --install vk-nersc ./chart \
  --set apiBackend=sfapi
```

## Create Workload Credential Secrets

### NERSC IRI Bearer Token Secret (default `iri` backend)
```bash
kubectl create secret generic iri-bearer \
  --from-file=bearer_token="$HOME/.ssh/nersc-token"
```

(Or directly from an environment variable: `kubectl create secret generic iri-bearer --from-literal=bearer_token="$IRI_API_TOKEN"`.)

### Globus Staging Secret (optional)
```bash
# Client credentials
kubectl create secret generic globus-client \
  --from-literal=client_id="$GLOBUS_CLIENT_ID" \
  --from-literal=client_secret="$GLOBUS_CLIENT_SECRET"

# Or Transfer API bearer token
kubectl create secret generic globus-client \
  --from-literal=bearer_token="$GLOBUS_BEARER_TOKEN"

# Or refresh token + confidential client
kubectl create secret generic globus-client \
  --from-literal=client_id="$GLOBUS_CLIENT_ID" \
  --from-literal=client_secret="$GLOBUS_CLIENT_SECRET" \
  --from-literal=refresh_token="$GLOBUS_REFRESH_TOKEN"
```

### Legacy Superfacility API Secrets (`sfapi` backend)
```bash
# OIDC client credentials
kubectl create secret generic sfapi-client \
  --from-file=sf_api.json=./sf_api.json

# Or existing SFAPI bearer token
kubectl create secret generic sfapi-bearer \
  --from-literal=bearer_token="$SFAPI_BEARER_TOKEN"
```

## Enable StatefulSet via Helm Values
```yaml
statefulset:
  enabled: true
  name: hpc-stateful
  replicas: 3
  account: m1234
  backend: "" # Optional per-StatefulSet override ("iri" or "sfapi")
  credentialSecretName: iri-bearer
  credentialSecretKey: bearer_token
  transferMode: globus
  scratchBase: "/pscratch/sd/a/alice/vk-provider-nersc"
  globusCredentialSecretName: globus-client
  globusCredentialSecretKey: ""
  globusStagingCollectionID: nersc-collection-id
  inputSource: "globus://source-collection-id/path/to/data"
  outputDest: "globus://destination-collection-id/path/to/output"
  stageOut: "true"
  nodeSelector: perlmutter-vk
  container:
    name: compute
    image: registry.example.com/compute:latest
    command: ["python"]
    args: ["compute.py"]
  volumeMounts:
    - name: data
      mountPath: /mnt/data
      readOnly: false
  volumes:
    - name: data
      claimName: hpc-data-pvc
```

## Upgrade
```bash
helm upgrade vk-nersc ./chart -f chart/values-production.yaml
```

## Uninstall
```bash
helm uninstall vk-nersc
```
