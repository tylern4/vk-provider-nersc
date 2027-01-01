package provider

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

type fakeBearerTokenSource struct {
	token string
	calls *int32
}

func (s fakeBearerTokenSource) Token(ctx context.Context) (string, error) {
	if s.calls != nil {
		atomic.AddInt32(s.calls, 1)
	}
	return s.token, nil
}

func TestSecretTokenResolverReadsCredentialJSONFromPodSecretAnnotation(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "sfapi-client",
			Namespace:       "workloads",
			ResourceVersion: "1",
		},
		Data: map[string][]byte{
			"sf_api.json": []byte(`{"client_id":"client-1234567","secret":{"kty":"RSA","n":"test"}}`),
		},
	})
	resolver := NewSecretTokenResolver(client.CoreV1())
	resolver.tokenURL = "https://oidc.example/token"
	var gotClientID string
	var gotJWK string
	var gotTokenURL string
	var sourceCalls int32
	resolver.tokenSourceFactory = func(clientID string, jwkJSON []byte, tokenURL string) (bearerTokenSource, error) {
		gotClientID = clientID
		gotJWK = string(jwkJSON)
		gotTokenURL = tokenURL
		return fakeBearerTokenSource{token: "access-token", calls: &sourceCalls}, nil
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo",
			Namespace: "workloads",
			Annotations: map[string]string{
				annotationCredentialSecretName: "sfapi-client",
			},
		},
	}

	token, err := resolver.TokenForPod(context.Background(), pod)
	if err != nil {
		t.Fatalf("TokenForPod returned error: %v", err)
	}
	if token != "access-token" {
		t.Fatalf("token = %q, want access-token", token)
	}
	if gotClientID != "client-1234567" {
		t.Fatalf("clientID = %q", gotClientID)
	}
	if gotJWK != `{"kty":"RSA","n":"test"}` {
		t.Fatalf("jwk = %q", gotJWK)
	}
	if gotTokenURL != "https://oidc.example/token" {
		t.Fatalf("tokenURL = %q", gotTokenURL)
	}

	token, err = resolver.TokenForPod(context.Background(), pod)
	if err != nil {
		t.Fatalf("second TokenForPod returned error: %v", err)
	}
	if token != "access-token" || sourceCalls != 2 {
		t.Fatalf("cached source token = %q sourceCalls = %d, want token and same source called twice", token, sourceCalls)
	}
}

func TestSecretTokenResolverReadsSeparateClientIDAndJWKKeys(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sfapi-client",
			Namespace: "workloads",
		},
		Data: map[string][]byte{
			"client_id": []byte(" client-1234567 "),
			"jwk":       []byte(`{"kty":"RSA","n":"test"}`),
		},
	})
	resolver := NewSecretTokenResolver(client.CoreV1())
	resolver.tokenSourceFactory = func(clientID string, jwkJSON []byte, tokenURL string) (bearerTokenSource, error) {
		if clientID != "client-1234567" {
			t.Fatalf("clientID = %q", clientID)
		}
		if string(jwkJSON) != `{"kty":"RSA","n":"test"}` {
			t.Fatalf("jwk = %q", string(jwkJSON))
		}
		return fakeBearerTokenSource{token: "access-token"}, nil
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo",
			Namespace: "workloads",
			Annotations: map[string]string{
				annotationCredentialSecretName: "sfapi-client",
			},
		},
	}

	token, err := resolver.TokenForPod(context.Background(), pod)
	if err != nil {
		t.Fatalf("TokenForPod returned error: %v", err)
	}
	if token != "access-token" {
		t.Fatalf("token = %q, want access-token", token)
	}
}

func TestSecretTokenResolverReadsRawBearerTokenSecret(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sf-job-token",
			Namespace: "workloads",
		},
		Data: map[string][]byte{
			"bearer_token": []byte(" job-token \n"),
		},
	})
	resolver := NewSecretTokenResolver(client.CoreV1())
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo",
			Namespace: "workloads",
			Annotations: map[string]string{
				annotationTokenSecretName: "sf-job-token",
			},
		},
	}

	token, err := resolver.TokenForPod(context.Background(), pod)
	if err != nil {
		t.Fatalf("TokenForPod returned error: %v", err)
	}
	if token != "job-token" {
		t.Fatalf("token = %q, want job-token", token)
	}
}

func TestSecretTokenResolverReadsSFAPIBearerTokenKey(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "sfapi-bearer", Namespace: "workloads"},
		Data:       map[string][]byte{defaultBearerTokenSecretKey: []byte(" sfapi-access-token ")},
	})
	resolver := NewSecretTokenResolver(client.CoreV1())
	resolver.tokenSourceFactory = func(string, []byte, string) (bearerTokenSource, error) {
		t.Fatal("client credential token source should not be created")
		return nil, nil
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "demo", Namespace: "workloads",
		Annotations: map[string]string{annotationCredentialSecretName: "sfapi-bearer"},
	}}

	token, err := resolver.TokenForPod(context.Background(), pod)
	if err != nil {
		t.Fatalf("TokenForPod returned error: %v", err)
	}
	if token != "sfapi-access-token" {
		t.Fatalf("token = %q", token)
	}
}

func TestSecretTokenResolverRejectsRemovedTokenKey(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "sf-job-token", Namespace: "workloads"},
		Data:       map[string][]byte{removedTokenSecretKey: []byte("legacy-token")},
	})
	resolver := NewSecretTokenResolver(client.CoreV1())
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "demo", Namespace: "workloads",
		Annotations: map[string]string{annotationTokenSecretName: "sf-job-token"},
	}}

	_, err := resolver.TokenForPod(context.Background(), pod)
	if err == nil || !strings.Contains(err.Error(), `"token"`) || !strings.Contains(err.Error(), defaultBearerTokenSecretKey) {
		t.Fatalf("error = %v, want migration hint pointing at bearer_token", err)
	}
}

func TestSecretTokenResolverRejectsBearerTokenInsideCredentialJSON(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "sfapi-bearer", Namespace: "workloads"},
		Data: map[string][]byte{
			defaultCredentialSecretKey: []byte(`{"bearer_token":"sfapi-access-token"}`),
		},
	})
	resolver := NewSecretTokenResolver(client.CoreV1())
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "demo", Namespace: "workloads",
		Annotations: map[string]string{annotationCredentialSecretName: "sfapi-bearer"},
	}}

	_, err := resolver.TokenForPod(context.Background(), pod)
	if err == nil || !strings.Contains(err.Error(), `missing client_id`) {
		t.Fatalf("error = %v, want missing client_id error because sf_api.json holds client credentials only", err)
	}
}

func TestSecretTokenResolverReadsRawBearerTokenFromRequestedCredentialKey(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "sfapi-bearer", Namespace: "workloads"},
		Data:       map[string][]byte{"my-token": []byte("sfapi-access-token")},
	})
	resolver := NewSecretTokenResolver(client.CoreV1())
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "demo", Namespace: "workloads",
		Annotations: map[string]string{
			annotationCredentialSecretName: "sfapi-bearer",
			annotationCredentialSecretKey:  "my-token",
		},
	}}

	token, err := resolver.TokenForPod(context.Background(), pod)
	if err != nil {
		t.Fatalf("TokenForPod returned error: %v", err)
	}
	if token != "sfapi-access-token" {
		t.Fatalf("token = %q", token)
	}
}

func TestSecretTokenResolverRequiresSecretAnnotation(t *testing.T) {
	resolver := NewSecretTokenResolver(fake.NewSimpleClientset().CoreV1())
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"}}

	_, err := resolver.TokenForPod(context.Background(), pod)
	if err == nil || !strings.Contains(err.Error(), annotationCredentialSecretName) {
		t.Fatalf("error = %v, want token secret annotation error", err)
	}
}

func TestSecretTokenResolverReportsSecretReadError(t *testing.T) {
	resolver := NewSecretTokenResolver(fake.NewSimpleClientset().CoreV1())
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo",
			Namespace: "workloads",
			Annotations: map[string]string{
				annotationTokenSecretName: "missing-secret",
			},
		},
	}

	_, err := resolver.TokenForPod(context.Background(), pod)
	if err == nil || !strings.Contains(err.Error(), "read Superfacility credential secret workloads/missing-secret") {
		t.Fatalf("error = %v, want secret read error", err)
	}
}

func TestSecretTokenResolverReportsMissingTokenKey(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sf-job-token",
			Namespace: "workloads",
		},
		Data: map[string][]byte{
			"other": []byte("job-token"),
		},
	})
	resolver := NewSecretTokenResolver(client.CoreV1())
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo",
			Namespace: "workloads",
			Annotations: map[string]string{
				annotationTokenSecretName: "sf-job-token",
				annotationTokenSecretKey:  "bearer_token",
			},
		},
	}

	_, err := resolver.TokenForPod(context.Background(), pod)
	if err == nil || !strings.Contains(err.Error(), `missing key "bearer_token"`) {
		t.Fatalf("error = %v, want missing key error", err)
	}
}

func TestSecretTokenResolverReportsEmptyToken(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sf-job-token",
			Namespace: "workloads",
		},
		Data: map[string][]byte{
			"bearer_token": []byte(" \n"),
		},
	})
	resolver := NewSecretTokenResolver(client.CoreV1())
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo",
			Namespace: "workloads",
			Annotations: map[string]string{
				annotationTokenSecretName: "sf-job-token",
			},
		},
	}

	_, err := resolver.TokenForPod(context.Background(), pod)
	if err == nil || !strings.Contains(err.Error(), `key "bearer_token" is empty`) {
		t.Fatalf("error = %v, want empty token error", err)
	}
}

func TestHasBackendCredentials(t *testing.T) {
	if HasBackendCredentials(nil) || HasIRICredentials(nil) || HasSuperfacilityCredentials(nil) {
		t.Fatal("nil pod should not report credentials")
	}

	plainPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "plain"}}
	if HasBackendCredentials(plainPod) {
		t.Fatal("pod without annotations should not report credentials")
	}

	iriCredPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:        "iri-cred",
		Annotations: map[string]string{annotationIRICredentialSecretName: "iri-secret"},
	}}
	if !HasIRICredentials(iriCredPod) || !HasBackendCredentials(iriCredPod) {
		t.Fatal("pod with nersc.iri/credentialSecretName should report IRI and backend credentials")
	}
	if HasSuperfacilityCredentials(iriCredPod) {
		t.Fatal("pod with only nersc.iri/credentialSecretName should not report Superfacility credentials")
	}

	iriTokPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:        "iri-tok",
		Annotations: map[string]string{annotationIRITokenSecretName: "iri-secret"},
	}}
	if !HasIRICredentials(iriTokPod) || !HasBackendCredentials(iriTokPod) {
		t.Fatal("pod with nersc.iri/tokenSecretName should report IRI and backend credentials")
	}

	sfCredPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:        "sf-cred",
		Annotations: map[string]string{annotationCredentialSecretName: "sf-secret"},
	}}
	if !HasSuperfacilityCredentials(sfCredPod) || !HasBackendCredentials(sfCredPod) {
		t.Fatal("pod with nersc.sf/credentialSecretName should report SFAPI and backend credentials")
	}
}

func TestSecretTokenResolverIRIBackendKeyResolution(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		secretData  map[string][]byte
		wantToken   string
	}{
		{
			name:        "bearer_token key",
			annotations: map[string]string{annotationIRICredentialSecretName: "iri-sec"},
			secretData:  map[string][]byte{"bearer_token": []byte("  iri-bearer-tok \n")},
			wantToken:   "iri-bearer-tok",
		},
		{
			name:        "iri_token key",
			annotations: map[string]string{annotationIRICredentialSecretName: "iri-sec"},
			secretData:  map[string][]byte{"iri_token": []byte("iri-specific-tok")},
			wantToken:   "iri-specific-tok",
		},
		{
			name:        "token fallback key accepted on IRI",
			annotations: map[string]string{annotationIRITokenSecretName: "iri-sec"},
			secretData:  map[string][]byte{"token": []byte("iri-legacy-tok")},
			wantToken:   "iri-legacy-tok",
		},
		{
			name: "precedence bearer_token over iri_token and token",
			annotations: map[string]string{
				annotationIRICredentialSecretName: "iri-sec",
			},
			secretData: map[string][]byte{
				"bearer_token": []byte("preferred-bearer"),
				"iri_token":    []byte("secondary-iri"),
				"token":        []byte("tertiary-token"),
			},
			wantToken: "preferred-bearer",
		},
		{
			name: "explicit custom key via nersc.iri/credentialSecretKey",
			annotations: map[string]string{
				annotationIRICredentialSecretName: "iri-sec",
				annotationIRICredentialSecretKey:  "my_static_jwt",
			},
			secretData: map[string][]byte{"my_static_jwt": []byte("custom-jwt-value")},
			wantToken:  "custom-jwt-value",
		},
		{
			name: "falls back to nersc.sf/credentialSecretName on IRI backend",
			annotations: map[string]string{
				annotationCredentialSecretName: "iri-sec",
			},
			secretData: map[string][]byte{"bearer_token": []byte("shared-bearer")},
			wantToken:  "shared-bearer",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := fake.NewSimpleClientset(&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "iri-sec", Namespace: "workloads"},
				Data:       tt.secretData,
			})
			resolver := NewSecretTokenResolver(client.CoreV1())
			resolver.tokenSourceFactory = func(string, []byte, string) (bearerTokenSource, error) {
				t.Fatal("SFAPI JWK tokenSourceFactory must not be invoked on IRI backend")
				return nil, nil
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "iri-pod",
					Namespace:   "workloads",
					Annotations: tt.annotations,
				},
			}

			got, err := resolver.TokenForPodBackend(context.Background(), pod, BackendIRI)
			if err != nil {
				t.Fatalf("TokenForPodBackend(BackendIRI) returned error: %v", err)
			}
			if got != tt.wantToken {
				t.Fatalf("token = %q, want %q", got, tt.wantToken)
			}
		})
	}
}

func TestSecretTokenResolverRejectsSFAPIJWKOnIRIWhileMintingOnSFAPI(t *testing.T) {
	client := fake.NewSimpleClientset(
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "sfapi-jwk-secret",
				Namespace:       "workloads",
				ResourceVersion: "1",
			},
			Data: map[string][]byte{
				"sf_api.json": []byte(`{"client_id":"client-abc","secret":{"kty":"RSA","n":"test"}}`),
			},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sfapi-split-jwk",
				Namespace: "workloads",
			},
			Data: map[string][]byte{
				"client_id": []byte("client-abc"),
				"jwk":       []byte(`{"kty":"RSA","n":"test"}`),
			},
		},
	)
	resolver := NewSecretTokenResolver(client.CoreV1())
	var sfapiMinted int32
	resolver.tokenSourceFactory = func(clientID string, jwkJSON []byte, tokenURL string) (bearerTokenSource, error) {
		return fakeBearerTokenSource{token: "minted-sfapi-jwt", calls: &sfapiMinted}, nil
	}

	// 1. Implicit key on IRI backend rejects sf_api.json JWK credentials with guidance.
	iriPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "iri-demo",
			Namespace: "workloads",
			Annotations: map[string]string{
				AnnotationBackend:                 string(BackendIRI),
				annotationIRICredentialSecretName: "sfapi-jwk-secret",
			},
		},
	}
	if _, err := resolver.TokenForPod(context.Background(), iriPod); err == nil ||
		!strings.Contains(err.Error(), "static bearer token") {
		t.Fatalf("expected static bearer token error on IRI for sf_api.json, got: %v", err)
	}

	// 2. Explicit key pointing at sf_api.json on IRI backend also rejects JWK JSON.
	iriExplicitKeyPod := iriPod.DeepCopy()
	iriExplicitKeyPod.Annotations[annotationIRICredentialSecretKey] = "sf_api.json"
	if _, err := resolver.TokenForPodBackend(context.Background(), iriExplicitKeyPod, BackendIRI); err == nil ||
		!strings.Contains(err.Error(), "SFAPI JWK") {
		t.Fatalf("expected SFAPI JWK rejection on IRI explicit key, got: %v", err)
	}

	// 3. Separate client_id + jwk keys on IRI backend also rejected clearly.
	iriSplitPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "iri-split",
			Namespace: "workloads",
			Annotations: map[string]string{
				annotationIRICredentialSecretName: "sfapi-split-jwk",
			},
		},
	}
	if _, err := resolver.TokenForPodBackend(context.Background(), iriSplitPod, BackendIRI); err == nil ||
		!strings.Contains(err.Error(), "static bearer token") {
		t.Fatalf("expected static bearer token error on IRI split JWK secret, got: %v", err)
	}
	if sfapiMinted != 0 {
		t.Fatalf("sfapiMinted = %d during IRI calls, want 0", sfapiMinted)
	}

	// 4. Same sfapi-jwk-secret on BackendSFAPI mints OIDC JWT cleanly (including via nersc.iri/* fallback).
	tok, err := resolver.TokenForPodBackend(context.Background(), iriPod, BackendSFAPI)
	if err != nil {
		t.Fatalf("TokenForPodBackend(BackendSFAPI) returned error: %v", err)
	}
	if tok != "minted-sfapi-jwt" || sfapiMinted != 1 {
		t.Fatalf("SFAPI token = %q (minted=%d), want minted-sfapi-jwt (minted=1)", tok, sfapiMinted)
	}
}

func TestSecretTokenResolverPairsSecretNameAndKeyWithinSameFamily(t *testing.T) {
	client := fake.NewSimpleClientset(
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "iri-bearer", Namespace: "workloads"},
			Data:       map[string][]byte{"bearer_token": []byte("iri-static-token")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "sfapi-client", Namespace: "workloads", ResourceVersion: "1"},
			Data:       map[string][]byte{"custom_sf.json": []byte(`{"client_id":"sf-id","secret":{"kty":"RSA","n":"test"}}`)},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "iri-custom", Namespace: "workloads"},
			Data:       map[string][]byte{"custom_iri_jwt": []byte("iri-custom-token")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "sf-default", Namespace: "workloads", ResourceVersion: "1"},
			Data:       map[string][]byte{"sf_api.json": []byte(`{"client_id":"sf-default-id","secret":{"kty":"RSA","n":"test"}}`)},
		},
	)
	resolver := NewSecretTokenResolver(client.CoreV1())
	resolver.tokenSourceFactory = func(clientID string, jwkJSON []byte, tokenURL string) (bearerTokenSource, error) {
		return fakeBearerTokenSource{token: "minted-" + clientID}, nil
	}

	// Case 1: Pod has nersc.iri/credentialSecretName (no IRI key) AND nersc.sf/credentialSecretName + nersc.sf/credentialSecretKey.
	// IRI resolution MUST NOT apply nersc.sf/credentialSecretKey ("custom_sf.json") to "iri-bearer".
	dualPod1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "dual-1",
			Namespace: "workloads",
			Annotations: map[string]string{
				annotationIRICredentialSecretName: "iri-bearer",
				annotationCredentialSecretName:    "sfapi-client",
				annotationCredentialSecretKey:     "custom_sf.json",
			},
		},
	}
	iriTok, err := resolver.TokenForPodBackend(context.Background(), dualPod1, BackendIRI)
	if err != nil || iriTok != "iri-static-token" {
		t.Fatalf("IRI token on dualPod1 = (%q, %v), want iri-static-token", iriTok, err)
	}
	sfTok, err := resolver.TokenForPodBackend(context.Background(), dualPod1, BackendSFAPI)
	if err != nil || sfTok != "minted-sf-id" {
		t.Fatalf("SFAPI token on dualPod1 = (%q, %v), want minted-sf-id", sfTok, err)
	}

	// Case 2: Pod has nersc.sf/credentialSecretName (no SF key, defaults to sf_api.json) AND nersc.iri/credentialSecretName + nersc.iri/credentialSecretKey.
	// SFAPI resolution MUST NOT apply nersc.iri/credentialSecretKey ("custom_iri_jwt") to "sf-default".
	dualPod2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "dual-2",
			Namespace: "workloads",
			Annotations: map[string]string{
				annotationCredentialSecretName:    "sf-default",
				annotationIRICredentialSecretName: "iri-custom",
				annotationIRICredentialSecretKey:  "custom_iri_jwt",
			},
		},
	}
	sfTok2, err := resolver.TokenForPodBackend(context.Background(), dualPod2, BackendSFAPI)
	if err != nil || sfTok2 != "minted-sf-default-id" {
		t.Fatalf("SFAPI token on dualPod2 = (%q, %v), want minted-sf-default-id", sfTok2, err)
	}
	iriTok2, err := resolver.TokenForPodBackend(context.Background(), dualPod2, BackendIRI)
	if err != nil || iriTok2 != "iri-custom-token" {
		t.Fatalf("IRI token on dualPod2 = (%q, %v), want iri-custom-token", iriTok2, err)
	}

	// Case 3: Within IRI family, nersc.iri/credentialSecretName does not borrow nersc.iri/tokenSecretKey.
	intraFamilyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "intra-iri",
			Namespace: "workloads",
			Annotations: map[string]string{
				annotationIRICredentialSecretName: "iri-bearer",
				annotationIRITokenSecretKey:       "nonexistent_key",
			},
		},
	}
	iriTok3, err := resolver.TokenForPodBackend(context.Background(), intraFamilyPod, BackendIRI)
	if err != nil || iriTok3 != "iri-static-token" {
		t.Fatalf("IRI token on intraFamilyPod = (%q, %v), want iri-static-token", iriTok3, err)
	}
}

func TestSecretTokenResolverDirectTokenForPodRoutesImplicitIRICredentials(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "iri-only-sec", Namespace: "workloads"},
		Data:       map[string][]byte{"iri_token": []byte("implicit-iri-bearer")},
	})
	resolver := NewSecretTokenResolver(client.CoreV1())

	// Note: nersc.vk/backend is omitted, and the secret uses "iri_token" (only recognized by IRI backend).
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "implicit-iri-pod",
			Namespace: "workloads",
			Annotations: map[string]string{
				annotationIRICredentialSecretName: "iri-only-sec",
			},
		},
	}

	tok, err := resolver.TokenForPod(context.Background(), pod)
	if err != nil {
		t.Fatalf("TokenForPod(implicit IRI pod) returned error: %v", err)
	}
	if tok != "implicit-iri-bearer" {
		t.Fatalf("TokenForPod = %q, want implicit-iri-bearer", tok)
	}
}
