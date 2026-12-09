// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumepoollet

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// dockerConfig is the part of a .dockerconfigjson document the volumepoollet
// reads: the credentials per registry. credsStore and credHelpers mean
// nothing in a Secret.
type dockerConfig struct {
	Auths map[string]dockerAuth `json:"auths"`
}

type dockerAuth struct {
	Username      string `json:"username"`
	Password      string `json:"password"`
	Auth          string `json:"auth"`
	IdentityToken string `json:"identitytoken"`
}

// PullSecretAuth returns the credentials secret, a pull Secret of type
// kubernetes.io/dockerconfigjson, holds for registry (see RegistryAuth).
func PullSecretAuth(secret *corev1.Secret, registry string) (*volumeruntimev1alpha1.RegistryAuth, error) {
	if secret.Type != corev1.SecretTypeDockerConfigJson {
		return nil, fmt.Errorf("type %q, want %s", secret.Type, corev1.SecretTypeDockerConfigJson)
	}
	return RegistryAuth(secret.Data[corev1.DockerConfigJsonKey], registry)
}

// RegistryAuth returns the credentials a .dockerconfigjson document holds for
// registry, a host with its port when it has one ("docker.io" for Docker
// Hub), or nil when it has no entry for it: the pull is then anonymous.
//
// The entry is the one whose key is registry; otherwise the first, in key
// order, whose key names registry once its scheme and path are dropped (see
// registryHost). Wildcard keys are not matched. An entry's identity token
// wins; otherwise its username and password, or its auth, base64 of
// "user:password".
func RegistryAuth(dockerConfigJSON []byte, registry string) (*volumeruntimev1alpha1.RegistryAuth, error) {
	var cfg dockerConfig
	if err := json.Unmarshal(dockerConfigJSON, &cfg); err != nil {
		return nil, fmt.Errorf("not a dockerconfigjson: %s", jsonProblem(err))
	}
	key, found := registry, false
	if _, found = cfg.Auths[registry]; !found {
		for _, k := range slices.Sorted(maps.Keys(cfg.Auths)) {
			if registryHost(k) == registry {
				key, found = k, true
				break
			}
		}
	}
	if !found {
		return nil, nil
	}
	entry := cfg.Auths[key]
	switch {
	case entry.IdentityToken != "":
		return &volumeruntimev1alpha1.RegistryAuth{IdentityToken: entry.IdentityToken}, nil
	case entry.Username != "" || entry.Password != "":
		return &volumeruntimev1alpha1.RegistryAuth{Username: entry.Username, Password: entry.Password}, nil
	case entry.Auth != "":
		raw, err := base64.StdEncoding.DecodeString(entry.Auth)
		user, password, ok := strings.Cut(string(raw), ":")
		if err != nil || !ok {
			return nil, fmt.Errorf("the auth of %s is not base64 of user:password", key)
		}
		return &volumeruntimev1alpha1.RegistryAuth{Username: user, Password: password}, nil
	default:
		return nil, fmt.Errorf("the entry for %s has no credentials", key)
	}
}

// jsonProblem describes why a .dockerconfigjson document did not decode
// without quoting any of it: the error ends up in the Volume's condition, and
// a syntax error's message quotes the character it stopped at, which may be
// part of a credential.
func jsonProblem(err error) string {
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syntaxErr):
		return fmt.Sprintf("invalid JSON at offset %d", syntaxErr.Offset)
	case errors.As(err, &typeErr):
		return fmt.Sprintf("%s has the wrong type", typeErr.Field)
	default:
		return "invalid JSON"
	}
}

// registryHost is the registry host a .dockerconfigjson key names: the key
// without its scheme and path, with Docker Hub's legacy hosts as docker.io,
// which is how ociref.Registry names Docker Hub.
func registryHost(key string) string {
	host := key
	if _, rest, ok := strings.Cut(host, "://"); ok {
		host = rest
	}
	if h, _, ok := strings.Cut(host, "/"); ok {
		host = h
	}
	switch host {
	case "index.docker.io", "registry-1.docker.io":
		return "docker.io"
	}
	return host
}
