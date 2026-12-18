// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"encoding/base64"
	"strings"
	"testing"

	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

func TestRegistryAuth(t *testing.T) {
	config := func(auths string) []byte { return []byte(`{"auths":{` + auths + `}}`) }
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	alice := &volumeruntimev1alpha1.RegistryAuth{Username: "alice", Password: "pw"}
	tests := []struct {
		name     string
		json     []byte
		registry string
		want     *volumeruntimev1alpha1.RegistryAuth
		wantErr  string
	}{
		{name: "username and password", json: config(`"registry.example.com":{"username":"alice","password":"pw"}`), registry: "registry.example.com", want: alice},
		{name: "auth decoded", json: config(`"registry.example.com":{"auth":"` + encode("bob:s3:cret") + `"}`), registry: "registry.example.com",
			want: &volumeruntimev1alpha1.RegistryAuth{Username: "bob", Password: "s3:cret"}},
		{name: "an identity token wins", json: config(`"registry.example.com":{"username":"alice","password":"pw","identitytoken":"tok"}`), registry: "registry.example.com",
			want: &volumeruntimev1alpha1.RegistryAuth{IdentityToken: "tok"}},
		{name: "a key with a scheme and a path", json: config(`"https://registry.example.com/v2/":{"username":"alice","password":"pw"}`), registry: "registry.example.com", want: alice},
		{name: "Docker Hub's legacy key", json: config(`"https://index.docker.io/v1/":{"username":"alice","password":"pw"}`), registry: "docker.io", want: alice},
		{name: "the exact key wins", json: config(`"https://registry.example.com":{"username":"bob","password":"x"},"registry.example.com":{"username":"alice","password":"pw"}`),
			registry: "registry.example.com", want: alice},
		{name: "the port matters", json: config(`"registry.example.com:5000":{"username":"alice","password":"pw"}`), registry: "registry.example.com"},
		{name: "a key in another case", json: config(`"Registry.Example.COM":{"username":"alice","password":"pw"}`), registry: "registry.example.com", want: alice},
		{name: "a registry in another case", json: config(`"registry.example.com":{"username":"alice","password":"pw"}`), registry: "REGISTRY.example.com", want: alice},
		{name: "Docker Hub's legacy key in another case", json: config(`"HTTPS://Index.Docker.IO/v1/":{"username":"alice","password":"pw"}`), registry: "docker.io", want: alice},
		{name: "no entry: anonymous", json: config(`"other.example.com":{"username":"alice","password":"pw"}`), registry: "registry.example.com"},
		{name: "not JSON", json: []byte("{"), registry: "registry.example.com", wantErr: "not a dockerconfigjson"},
		{name: "no document", registry: "registry.example.com", wantErr: "not a dockerconfigjson"},
		{name: "an entry without credentials", json: config(`"registry.example.com":{}`), registry: "registry.example.com", wantErr: "no credentials"},
		{name: "auth overrides username and password", json: config(`"registry.example.com":{"username":"alice","password":"pw","auth":"` + encode("bob:s3cret") + `"}`),
			registry: "registry.example.com", want: &volumeruntimev1alpha1.RegistryAuth{Username: "bob", Password: "s3cret"}},
		{name: "a username without a password", json: config(`"registry.example.com":{"username":"alice"}`), registry: "registry.example.com", wantErr: "no credentials"},
		{name: "a password without a username", json: config(`"registry.example.com":{"password":"pw"}`), registry: "registry.example.com", wantErr: "no credentials"},
		{name: "an auth that is not user:password", json: config(`"registry.example.com":{"auth":"` + encode("nocolon") + `"}`), registry: "registry.example.com",
			wantErr: "not base64 of user:password"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := RegistryAuth(tt.json, tt.registry)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("RegistryAuth = %v, %v; want an error containing %q", got, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(got, tt.want) {
				t.Fatalf("RegistryAuth = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestPullSecretAuth(t *testing.T) {
	secret := &corev1.Secret{
		Type: corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(`{"auths":{"registry.example.com":{"username":"alice","password":"pw"}}}`)},
	}
	got, err := PullSecretAuth(secret, "registry.example.com")
	if err != nil || got.GetUsername() != "alice" || got.GetPassword() != "pw" {
		t.Fatalf("PullSecretAuth = %v, %v; want alice's credentials", got, err)
	}
	secret.Type = corev1.SecretTypeOpaque
	if _, err := PullSecretAuth(secret, "registry.example.com"); err == nil || !strings.Contains(err.Error(), string(corev1.SecretTypeDockerConfigJson)) {
		t.Fatalf("an Opaque Secret: %v, want an error naming %s", err, corev1.SecretTypeDockerConfigJson)
	}
}

// TestRegistryAuthErrorsHoldNoSecret checks that an error, which ends up in a
// Volume's condition, never quotes a value of the document.
func TestRegistryAuthErrorsHoldNoSecret(t *testing.T) {
	for name, doc := range map[string]string{
		"a number where a string belongs": `{"auths":{"registry.example.com":{"username":"alice","password":4711}}}`,
		"broken JSON":                     `{"auths":{"registry.example.com":{"password":"4711"`,
		"a value of the wrong type":       `{"auths":{"registry.example.com":4711}}`,
		"an unquoted value":               `{"auths":{"registry.example.com":{"password":4711x}}}`,
	} {
		_, err := RegistryAuth([]byte(doc), "registry.example.com")
		if err == nil || !strings.Contains(err.Error(), "not a dockerconfigjson") || strings.Contains(err.Error(), "4711") || strings.Contains(err.Error(), "'x'") {
			t.Errorf("%s: got %v, want a dockerconfigjson error that does not quote the document", name, err)
		}
	}
}

func TestRedact(t *testing.T) {
	auth := &volumeruntimev1alpha1.RegistryAuth{Username: "alice", Password: "hunter22", IdentityToken: "tok-9f8e"}
	for in, want := range map[string]string{
		"401 for alice with hunter22":       "401 for alice with ***",
		"token tok-9f8e expired; hunter22x": "token *** expired; ***x",
		"nothing to hide":                   "nothing to hide",
	} {
		if got := Redact(in, auth); got != want {
			t.Errorf("Redact(%q) = %q, want %q", in, got, want)
		}
	}
	if got := Redact("an empty password hides nothing", &volumeruntimev1alpha1.RegistryAuth{Username: "alice"}); got != "an empty password hides nothing" {
		t.Errorf("Redact with no secrets = %q", got)
	}
	if got := Redact("anonymous", nil); got != "anonymous" {
		t.Errorf("Redact without credentials = %q", got)
	}
	short := &volumeruntimev1alpha1.RegistryAuth{Username: "alice", Password: "pw"}
	if got := Redact("a pw of 2 characters", short); got != "a pw of 2 characters" {
		t.Errorf("Redact of a password shorter than 8 characters = %q, want the message kept", got)
	}
	basic := base64.StdEncoding.EncodeToString([]byte("alice:pw"))
	if got := Redact("Authorization: Basic "+basic, short); got != "Authorization: Basic ***" {
		t.Errorf("Redact of a Basic auth echo = %q, want it replaced", got)
	}

	err := RedactError(eristatus.Conflict("bad credentials hunter22"), auth)
	if strings.Contains(err.Error(), "hunter22") || !strings.Contains(err.Error(), "***") {
		t.Fatalf("RedactError = %q, want the password replaced", err)
	}
	if eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("RedactError lost the ERI reason: %q", eristatus.Reason(err))
	}
	if st, _ := status.FromError(err); strings.Contains(st.Message(), "hunter22") {
		t.Fatalf("the redacted error's status message is %q", st.Message())
	}
}
