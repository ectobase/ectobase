// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package redact removes known secrets from the messages and errors a
// manager writes to a condition, a log or a returned error. An ERI provider
// must never echo the credentials it is given, so this is a defence in
// depth: a provider that does is not trusted to have masked them.
package redact

import (
	"cmp"
	"encoding/base64"
	"slices"
	"strings"
)

// MinLength is the length below which a value is not redacted: a password
// of a few characters would replace those characters wherever they appear
// in a message, mangling it, and hides too little to be worth it.
const MinLength = 8

// Mask is what a redacted value is replaced with.
const Mask = "***"

// Secrets are the values to redact. The zero value redacts nothing.
type Secrets []string

// Add adds values, skipping those shorter than MinLength.
func (s *Secrets) Add(values ...string) {
	for _, v := range values {
		if len(v) >= MinLength && !slices.Contains(*s, v) {
			*s = append(*s, v)
		}
	}
}

// AddBasic adds the HTTP Basic credentials of user and password, base64 of
// "user:password", which a registry or a client library may echo in an
// error. Nothing is added without a password.
func (s *Secrets) AddBasic(user, password string) {
	if password != "" {
		s.Add(base64.StdEncoding.EncodeToString([]byte(user + ":" + password)))
	}
}

// String returns msg with every secret replaced by Mask. Longer secrets are
// replaced first, so a secret that contains another is replaced whole.
func (s Secrets) String(msg string) string {
	ordered := slices.SortedStableFunc(slices.Values(s), func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	for _, v := range ordered {
		msg = strings.ReplaceAll(msg, v, Mask)
	}
	return msg
}

// Error is err with its message redacted (see String), nil for nil, and err
// itself when its message holds no secret. It wraps err, so its gRPC
// status, code and ERI reason are still found, and the status's message is
// the redacted one.
func (s Secrets) Error(err error) error {
	if err == nil {
		return nil
	}
	msg := s.String(err.Error())
	if msg == err.Error() {
		return err
	}
	return &redactedError{err: err, msg: msg}
}

type redactedError struct {
	err error
	msg string
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }

// Withhold is err with its message replaced by why: for an error whose
// secrets are not known, so it cannot be redacted. It wraps err, so its
// gRPC code and ERI reason are still found, but a status built from it
// carries why as its message.
func Withhold(err error, why string) error {
	if err == nil {
		return nil
	}
	return &redactedError{err: err, msg: why}
}
