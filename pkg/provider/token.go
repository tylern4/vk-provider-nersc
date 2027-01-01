package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coreclientv1 "k8s.io/client-go/kubernetes/typed/core/v1"

	"vk-provider-nersc/pkg/superfacility"
)

const (
	annotationIRICredentialSecretName = "nersc.iri/credentialSecretName"
	annotationIRICredentialSecretKey  = "nersc.iri/credentialSecretKey"
	annotationIRITokenSecretName      = "nersc.iri/tokenSecretName"
	annotationIRITokenSecretKey       = "nersc.iri/tokenSecretKey"

	annotationCredentialSecretName = "nersc.sf/credentialSecretName"
	annotationCredentialSecretKey  = "nersc.sf/credentialSecretKey"

	defaultCredentialSecretKey  = "sf_api.json"
	defaultClientIDSecretKey    = "client_id"
	defaultJWKSecretKey         = "jwk"
	defaultSecretJWKKey         = "secret"
	defaultBearerTokenSecretKey = "bearer_token"
	defaultIRITokenSecretKey    = "iri_token"

	// removedTokenSecretKey held raw bearer tokens on SFAPI before the key was renamed.
	// On SFAPI it is rejected with a migration hint; on IRI it is accepted as a fallback
	// after "bearer_token" and "iri_token".
	removedTokenSecretKey = "token"
)

// BackendTokenResolver is an optional extension of TokenResolver that resolves
// credentials tailored to a Pod's target facility API backend ("iri" vs "sfapi").
type BackendTokenResolver interface {
	TokenResolver
	TokenForPodBackend(ctx context.Context, pod *corev1.Pod, backend BackendType) (string, error)
}

type bearerTokenSource interface {
	Token(context.Context) (string, error)
}

type tokenSourceFactory func(clientID string, jwkJSON []byte, tokenURL string) (bearerTokenSource, error)

type SecretTokenResolver struct {
	secrets            coreclientv1.SecretsGetter
	tokenURL           string
	tokenSourceFactory tokenSourceFactory
	mu                 sync.Mutex
	sources            map[string]cachedSecretTokenSource
}

type cachedSecretTokenSource struct {
	resourceVersion string
	source          bearerTokenSource
}

type sfapiCredentialFile struct {
	ClientID string          `json:"client_id"`
	Secret   json.RawMessage `json:"secret"`
	JWK      json.RawMessage `json:"jwk"`
}

type sfapiClientCredential struct {
	ClientID string
	JWK      []byte
}

func NewSecretTokenResolver(secrets coreclientv1.SecretsGetter) *SecretTokenResolver {
	return &SecretTokenResolver{
		secrets:  secrets,
		tokenURL: superfacility.DefaultTokenURL,
		tokenSourceFactory: func(clientID string, jwkJSON []byte, tokenURL string) (bearerTokenSource, error) {
			return superfacility.NewPrivateKeyJWTTokenSource(clientID, jwkJSON, tokenURL)
		},
		sources: make(map[string]cachedSecretTokenSource),
	}
}

// HasIRICredentials reports whether pod carries IRI credential/token Secret annotations.
func HasIRICredentials(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	return getAnnotation(pod, annotationIRICredentialSecretName) != "" ||
		getAnnotation(pod, annotationIRITokenSecretName) != ""
}

// HasSuperfacilityCredentials reports whether pod carries Superfacility credential/token Secret annotations.
func HasSuperfacilityCredentials(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	return getAnnotation(pod, annotationCredentialSecretName) != "" ||
		getAnnotation(pod, annotationTokenSecretName) != ""
}

// HasBackendCredentials reports whether pod carries either IRI (nersc.iri/*) or
// Superfacility (nersc.sf/*) credential/token Secret annotations.
func HasBackendCredentials(pod *corev1.Pod) bool {
	return HasIRICredentials(pod) || HasSuperfacilityCredentials(pod)
}

func (r *SecretTokenResolver) TokenForPod(ctx context.Context, pod *corev1.Pod) (string, error) {
	if pod != nil {
		switch BackendType(strings.ToLower(getAnnotation(pod, AnnotationBackend))) {
		case BackendIRI:
			return r.TokenForPodBackend(ctx, pod, BackendIRI)
		case BackendSFAPI:
			return r.TokenForPodBackend(ctx, pod, BackendSFAPI)
		case "":
			if HasIRICredentials(pod) && !HasSuperfacilityCredentials(pod) {
				return r.TokenForPodBackend(ctx, pod, BackendIRI)
			}
		}
	}
	return r.TokenForPodBackend(ctx, pod, BackendSFAPI)
}

func (r *SecretTokenResolver) TokenForPodBackend(ctx context.Context, pod *corev1.Pod, backend BackendType) (string, error) {
	if r == nil || r.secrets == nil {
		return "", fmt.Errorf("Kubernetes secret client is not configured")
	}
	if pod == nil {
		return "", fmt.Errorf("pod is required")
	}

	if BackendType(strings.ToLower(strings.TrimSpace(string(backend)))) == BackendIRI {
		return r.iriTokenForPod(ctx, pod)
	}
	return r.sfapiTokenForPod(ctx, pod)
}

type secretAnnotationPair struct {
	nameAnnotation string
	keyAnnotation  string
}

func resolvePairedSecretRef(pod *corev1.Pod, pairs ...secretAnnotationPair) (string, string) {
	for _, pair := range pairs {
		if name := getAnnotation(pod, pair.nameAnnotation); name != "" {
			return name, getAnnotation(pod, pair.keyAnnotation)
		}
	}
	return "", ""
}

func (r *SecretTokenResolver) iriTokenForPod(ctx context.Context, pod *corev1.Pod) (string, error) {
	secretName, secretKey := resolvePairedSecretRef(pod,
		secretAnnotationPair{annotationIRICredentialSecretName, annotationIRICredentialSecretKey},
		secretAnnotationPair{annotationIRITokenSecretName, annotationIRITokenSecretKey},
		secretAnnotationPair{annotationCredentialSecretName, annotationCredentialSecretKey},
		secretAnnotationPair{annotationTokenSecretName, annotationTokenSecretKey},
	)
	if secretName == "" {
		return "", fmt.Errorf("%s is required", annotationIRICredentialSecretName)
	}
	namespace := pod.Namespace
	if namespace == "" {
		namespace = "default"
	}

	secret, err := r.secrets.Secrets(namespace).Get(ctx, secretName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("read IRI credential secret %s/%s: %w", namespace, secretName, err)
	}

	return iriBearerTokenFromSecret(secret, namespace, secretKey)
}

func iriBearerTokenFromSecret(secret *corev1.Secret, fallbackNamespace, requestedKey string) (string, error) {
	if secret == nil {
		return "", fmt.Errorf("IRI credential secret is required")
	}
	ns := firstNonEmpty(secret.Namespace, fallbackNamespace)

	if requestedKey != "" {
		data, ok := secret.Data[requestedKey]
		if !ok {
			return "", fmt.Errorf("IRI credential secret %s/%s missing key %q", ns, secret.Name, requestedKey)
		}
		return parseIRIBearerTokenData(ns, secret.Name, requestedKey, data)
	}

	for _, key := range []string{defaultBearerTokenSecretKey, defaultIRITokenSecretKey, removedTokenSecretKey} {
		if data, ok := secret.Data[key]; ok {
			return parseIRIBearerTokenData(ns, secret.Name, key, data)
		}
	}

	if hasSFAPICredentialKeys(secret) {
		return "", fmt.Errorf(
			"IRI credential secret %s/%s contains SFAPI JWK client credentials; the IRI backend requires a static bearer token under key %q, %q, or %q",
			ns, secret.Name, defaultBearerTokenSecretKey, defaultIRITokenSecretKey, removedTokenSecretKey,
		)
	}

	return "", fmt.Errorf(
		"IRI credential secret %s/%s missing bearer token key (%q, %q, or %q)",
		ns, secret.Name, defaultBearerTokenSecretKey, defaultIRITokenSecretKey, removedTokenSecretKey,
	)
}

func parseIRIBearerTokenData(namespace, secretName, key string, data []byte) (string, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return "", fmt.Errorf("IRI bearer token secret %s/%s key %q is empty", namespace, secretName, key)
	}

	if trimmed[0] == '{' || trimmed[0] == '[' {
		if looksLikeSFAPICredentialJSON(trimmed) {
			return "", fmt.Errorf(
				"IRI credential secret %s/%s key %q contains SFAPI JWK client credentials; the IRI backend requires a static bearer token, not SFAPI JWK client credentials",
				namespace, secretName, key,
			)
		}
		return "", fmt.Errorf(
			"IRI credential secret %s/%s key %q contains a JSON structure; the IRI backend requires a raw static bearer token string",
			namespace, secretName, key,
		)
	}

	if trimmed[0] == '"' && json.Valid(trimmed) {
		var unquoted string
		if err := json.Unmarshal(trimmed, &unquoted); err == nil {
			token := strings.TrimSpace(unquoted)
			if token == "" {
				return "", fmt.Errorf("IRI bearer token secret %s/%s key %q is empty", namespace, secretName, key)
			}
			return token, nil
		}
	}

	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", fmt.Errorf("IRI bearer token secret %s/%s key %q is empty", namespace, secretName, key)
	}
	return token, nil
}

func looksLikeSFAPICredentialJSON(data []byte) bool {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil || obj == nil {
		return false
	}
	for _, k := range []string{"client_id", "jwk", "secret", "kty"} {
		if _, exists := obj[k]; exists {
			return true
		}
	}
	return false
}

func hasSFAPICredentialKeys(secret *corev1.Secret) bool {
	if secret == nil || len(secret.Data) == 0 {
		return false
	}
	if data, ok := secret.Data[defaultCredentialSecretKey]; ok {
		if len(bytes.TrimSpace(data)) > 0 {
			return true
		}
	}
	for _, k := range []string{defaultClientIDSecretKey, defaultJWKSecretKey} {
		if data, ok := secret.Data[k]; ok && len(bytes.TrimSpace(data)) > 0 {
			return true
		}
	}
	return false
}

func (r *SecretTokenResolver) sfapiTokenForPod(ctx context.Context, pod *corev1.Pod) (string, error) {
	secretName, secretKey := resolvePairedSecretRef(pod,
		secretAnnotationPair{annotationCredentialSecretName, annotationCredentialSecretKey},
		secretAnnotationPair{annotationTokenSecretName, annotationTokenSecretKey},
		secretAnnotationPair{annotationIRICredentialSecretName, annotationIRICredentialSecretKey},
		secretAnnotationPair{annotationIRITokenSecretName, annotationIRITokenSecretKey},
	)
	if secretName == "" {
		return "", fmt.Errorf("%s is required", annotationCredentialSecretName)
	}
	namespace := pod.Namespace
	if namespace == "" {
		namespace = "default"
	}

	secret, err := r.secrets.Secrets(namespace).Get(ctx, secretName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("read Superfacility credential secret %s/%s: %w", namespace, secretName, err)
	}

	credential, err := credentialsFromSecret(secret, secretKey)
	if err == nil {
		return r.tokenForCredential(ctx, namespace, secret, credential)
	}

	if token, ok, tokenErr := bearerTokenFromSecret(secret, secretKey); ok || tokenErr != nil {
		if tokenErr != nil {
			return "", tokenErr
		}
		return token, nil
	}

	return "", err
}

func (r *SecretTokenResolver) tokenForCredential(ctx context.Context, namespace string, secret *corev1.Secret, credential sfapiClientCredential) (string, error) {
	source, err := r.tokenSourceForSecret(namespace, secret, credential)
	if err != nil {
		return "", err
	}
	token, err := source.Token(ctx)
	if err != nil {
		return "", fmt.Errorf("fetch Superfacility access token for secret %s/%s: %w", namespace, secret.Name, err)
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return "", fmt.Errorf("Superfacility access token for secret %s/%s is empty", namespace, secret.Name)
	}
	return token, nil
}

func (r *SecretTokenResolver) tokenSourceForSecret(namespace string, secret *corev1.Secret, credential sfapiClientCredential) (bearerTokenSource, error) {
	if r.tokenSourceFactory == nil {
		return nil, fmt.Errorf("Superfacility token source factory is not configured")
	}

	cacheKey := namespace + "/" + secret.Name
	r.mu.Lock()
	defer r.mu.Unlock()

	if cached, ok := r.sources[cacheKey]; ok && cached.resourceVersion == secret.ResourceVersion {
		return cached.source, nil
	}

	source, err := r.tokenSourceFactory(credential.ClientID, credential.JWK, r.tokenURL)
	if err != nil {
		return nil, fmt.Errorf("create Superfacility token source for secret %s: %w", cacheKey, err)
	}
	if r.sources == nil {
		r.sources = make(map[string]cachedSecretTokenSource)
	}
	r.sources[cacheKey] = cachedSecretTokenSource{
		resourceVersion: secret.ResourceVersion,
		source:          source,
	}
	return source, nil
}

func credentialsFromSecret(secret *corev1.Secret, requestedKey string) (sfapiClientCredential, error) {
	if secret == nil {
		return sfapiClientCredential{}, fmt.Errorf("Superfacility credential secret is required")
	}
	if requestedKey != "" {
		return credentialFromJSONKey(secret, requestedKey)
	}
	if _, ok := secret.Data[defaultCredentialSecretKey]; ok {
		return credentialFromJSONKey(secret, defaultCredentialSecretKey)
	}
	return credentialFromSeparateKeys(secret)
}

func credentialFromJSONKey(secret *corev1.Secret, key string) (sfapiClientCredential, error) {
	data, ok := secret.Data[key]
	if !ok {
		return sfapiClientCredential{}, fmt.Errorf("Superfacility credential secret %s/%s missing key %q", secret.Namespace, secret.Name, key)
	}
	var file sfapiCredentialFile
	if err := json.Unmarshal(data, &file); err != nil {
		return sfapiClientCredential{}, fmt.Errorf("decode Superfacility credential secret %s/%s key %q: %w", secret.Namespace, secret.Name, key, err)
	}
	return credentialFromFile(secret, file)
}

func credentialFromSeparateKeys(secret *corev1.Secret) (sfapiClientCredential, error) {
	clientID := strings.TrimSpace(string(secret.Data[defaultClientIDSecretKey]))
	if clientID == "" {
		return sfapiClientCredential{}, fmt.Errorf("Superfacility credential secret %s/%s missing key %q", secret.Namespace, secret.Name, defaultClientIDSecretKey)
	}
	jwkJSON := secret.Data[defaultJWKSecretKey]
	if len(jwkJSON) == 0 {
		jwkJSON = secret.Data[defaultSecretJWKKey]
	}
	if len(strings.TrimSpace(string(jwkJSON))) == 0 {
		return sfapiClientCredential{}, fmt.Errorf("Superfacility credential secret %s/%s missing key %q", secret.Namespace, secret.Name, defaultJWKSecretKey)
	}
	return sfapiClientCredential{ClientID: clientID, JWK: jwkJSON}, nil
}

func credentialFromFile(secret *corev1.Secret, file sfapiCredentialFile) (sfapiClientCredential, error) {
	clientID := strings.TrimSpace(file.ClientID)
	if clientID == "" {
		return sfapiClientCredential{}, fmt.Errorf("Superfacility credential secret %s/%s missing client_id", secret.Namespace, secret.Name)
	}

	jwkJSON := file.JWK
	if len(jwkJSON) == 0 {
		jwkJSON = file.Secret
	}
	jwkJSON, err := normalizeJWKJSON(jwkJSON)
	if err != nil {
		return sfapiClientCredential{}, fmt.Errorf("Superfacility credential secret %s/%s has invalid JWK: %w", secret.Namespace, secret.Name, err)
	}
	return sfapiClientCredential{ClientID: clientID, JWK: jwkJSON}, nil
}

func normalizeJWKJSON(raw json.RawMessage) ([]byte, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("missing JWK")
	}
	var asString string
	if err := json.Unmarshal(raw, &asString); err == nil {
		asString = strings.TrimSpace(asString)
		if asString == "" {
			return nil, fmt.Errorf("empty JWK")
		}
		return []byte(asString), nil
	}
	if !json.Valid(raw) {
		return nil, fmt.Errorf("JWK is not valid JSON")
	}
	return raw, nil
}

func bearerTokenFromSecret(secret *corev1.Secret, requestedKey string) (string, bool, error) {
	if secret == nil {
		return "", false, fmt.Errorf("Superfacility credential secret is required")
	}
	if requestedKey != "" {
		data, ok := secret.Data[requestedKey]
		if !ok {
			return "", false, nil
		}
		return bearerTokenFromData(secret, requestedKey, data)
	}

	if data, ok := secret.Data[defaultBearerTokenSecretKey]; ok {
		return validateBearerToken(secret, defaultBearerTokenSecretKey, string(data))
	}
	if _, ok := secret.Data[removedTokenSecretKey]; ok {
		return "", true, fmt.Errorf(
			"Superfacility token secret %s/%s stores the token under the removed key %q; move it to %q",
			secret.Namespace, secret.Name, removedTokenSecretKey, defaultBearerTokenSecretKey,
		)
	}
	return "", false, nil
}

func bearerTokenFromData(secret *corev1.Secret, key string, data []byte) (string, bool, error) {
	if json.Valid(data) {
		var token string
		if json.Unmarshal(data, &token) == nil {
			return validateBearerToken(secret, key, token)
		}
		return "", false, nil
	}
	return validateBearerToken(secret, key, string(data))
}

func validateBearerToken(secret *corev1.Secret, key, raw string) (string, bool, error) {
	token := strings.TrimSpace(raw)
	if token == "" {
		return "", true, fmt.Errorf("Superfacility bearer token secret %s/%s key %q is empty", secret.Namespace, secret.Name, key)
	}
	return token, true, nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			return value
		}
	}
	return ""
}
