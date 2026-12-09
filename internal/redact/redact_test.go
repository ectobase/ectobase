// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
)

func TestString(t *testing.T) {
	var s Secrets
	s.Add("hunter2-long", "tok-9f8e7d6c", "")
	for in, want := range map[string]string{
		"401 for alice with hunter2-long":           "401 for alice with ***",
		"token tok-9f8e7d6c expired; hunter2-longx": "token *** expired; ***x",
		"nothing to hide":                           "nothing to hide",
	} {
		if got := s.String(in); got != want {
			t.Errorf("String(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestShortValuesAreNotRedacted(t *testing.T) {
	var s Secrets
	s.Add("pw", "1234567")
	if got := s.String("pw 1234567 a password of 1234567 chars"); got != "pw 1234567 a password of 1234567 chars" {
		t.Fatalf("String = %q: a value shorter than %d characters mangles messages", got, MinLength)
	}
	s.Add("12345678")
	if got := s.String("key 12345678"); got != "key ***" {
		t.Fatalf("String = %q, want a value of %d characters redacted", got, MinLength)
	}
}

func TestBasicAuthIsRedacted(t *testing.T) {
	var s Secrets
	s.AddBasic("alice", "pw")
	basic := base64.StdEncoding.EncodeToString([]byte("alice:pw"))
	if got := s.String("Authorization: Basic " + basic + " refused"); got != "Authorization: Basic *** refused" {
		t.Fatalf("String = %q, want the Basic auth of alice:pw redacted", got)
	}
	var none Secrets
	none.AddBasic("alice", "")
	if len(none) != 0 {
		t.Fatalf("AddBasic without a password added %q", none)
	}
}

func TestLongerSecretsGoFirst(t *testing.T) {
	var s Secrets
	s.Add("secret-1", "secret-1-and-more")
	if got := s.String("got secret-1-and-more"); got != "got ***" {
		t.Fatalf("String = %q, want the longer secret redacted whole", got)
	}
}

func TestError(t *testing.T) {
	var s Secrets
	s.Add("hunter2-long")
	if s.Error(nil) != nil {
		t.Fatal("Error(nil) is not nil")
	}
	plain := errors.New("nothing to hide")
	if s.Error(plain) != plain {
		t.Fatal("Error changed an error that holds no secret")
	}
	err := s.Error(eristatus.Conflict("bad credentials hunter2-long"))
	if strings.Contains(err.Error(), "hunter2-long") || !strings.Contains(err.Error(), "***") {
		t.Fatalf("Error = %q, want the secret replaced", err)
	}
	if eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Error lost the ERI reason: %q", eristatus.Reason(err))
	}
	if st, _ := status.FromError(err); strings.Contains(st.Message(), "hunter2-long") {
		t.Fatalf("the redacted error's status message is %q", st.Message())
	}
}

func TestWithhold(t *testing.T) {
	if Withhold(nil, "why") != nil {
		t.Fatal("Withhold(nil) is not nil")
	}
	err := Withhold(eristatus.Conflict("bad credentials hunter2-long"), "withheld")
	if err.Error() != "withheld" || eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Withhold = %q (reason %q), want the message withheld and the reason kept", err, eristatus.Reason(err))
	}
}
