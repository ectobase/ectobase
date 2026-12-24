// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package statement signs and verifies release statements
// (core.ReleaseStatement): a host's VolumePlugin says that it let go of an
// attachment, and the storage backend releases the attachment on that word,
// without cutting the host off.
//
// Between the two the statement passes through objects that others may write.
// They judge nothing and can forge nothing: the plugin signs with a key of its
// own, and the backend verifies against the CA of the cell that its own record
// binds the attachment to.
//
// A plugin:
//
//	signer, err := statement.NewSigner(certPEM, keyPEM)
//	signed, err := signer.Sign(&corev1alpha1.ReleaseStatement{...})
//
// A backend, in Unpublish and AuthorizeHost:
//
//	st, err := statement.Judge(req.GetStatements(), roots, time.Now(), statement.Holder{...})
//	if err != nil { return nil, err } // RELEASE_REQUIRED or RELEASE_UNSURE
//
// and in Unpublish of a holder it already fenced, Late. A backend that ends host
// generations (core.HostIncarnation) also sets Holder.Generation, and asks
// Reason what a RELEASE_UNSURE rests on.
package statement

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

const (
	// domain precedes the statement in what is signed, so that no signature
	// the key makes for something else is one of a statement.
	domain = "ectobase.dev/eri/release-statement/v1\x00"

	// UserPrefix and Group are a plugin's identity in its certificate: CN
	// UserPrefix + host name, O Group.
	UserPrefix = "system:volumeplugin:"
	Group      = "ectobase:volume-plugins"

	// KeyUsage is the extended key usage of a plugin's certificate, its only
	// one: it signs statements and authenticates to no server.
	KeyUsage = x509.ExtKeyUsageCodeSigning

	// MaxEncoded is the most bytes an encoded statement has (Encode).
	MaxEncoded = 8 << 10
	// maxSize is what MaxEncoded leaves for the message.
	maxSize = MaxEncoded / 4 * 3
)

// Signer signs the statements of one host's plugin.
type Signer struct {
	key   crypto.Signer
	chain [][]byte
}

// NewSigner returns the signer of a certificate (chain) and its key, both PEM.
func NewSigner(certPEM, keyPEM []byte) (*Signer, error) {
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("the plugin's certificate: %w", err)
	}
	switch pair.PrivateKey.(type) {
	case *ecdsa.PrivateKey, ed25519.PrivateKey:
	default:
		return nil, fmt.Errorf("the plugin's key is a %T; statements are signed with ECDSA or Ed25519", pair.PrivateKey)
	}
	if err := isPlugin(pair.Leaf); err != nil {
		return nil, err
	}
	return &Signer{key: pair.PrivateKey.(crypto.Signer), chain: pair.Certificate}, nil
}

// Sign signs st. A statement no backend would take is refused.
func (s *Signer) Sign(st *corev1alpha1.ReleaseStatement) (*corev1alpha1.SignedStatement, error) {
	if err := validate(st); err != nil {
		return nil, err
	}
	raw, err := proto.Marshal(st)
	if err != nil {
		return nil, err
	}
	msg, opts := signedBytes(raw), crypto.SignerOpts(crypto.Hash(0))
	if _, ok := s.key.(*ecdsa.PrivateKey); ok {
		sum := sha256.Sum256(msg)
		msg, opts = sum[:], crypto.SHA256
	}
	sig, err := s.key.Sign(rand.Reader, msg, opts)
	if err != nil {
		return nil, fmt.Errorf("signing the release statement: %w", err)
	}
	signed := &corev1alpha1.SignedStatement{Statement: raw, Signature: sig, CertificateChain: s.chain}
	if n := proto.Size(signed); n > maxSize {
		return nil, fmt.Errorf("the signed release statement has %d bytes; at most %d are allowed", n, maxSize)
	}
	return signed, nil
}

// Holder is what a backend has on record of the attachment it is to release:
// what a statement must say to be about it.
type Holder struct {
	VolumeID, AttachmentID string
	Epoch, BindingRevision int64
	// HostName and HostUID are the host incarnation it was authorized on.
	HostName, HostUID string
	// Generation is the host generation it was authorized under. Empty for a
	// backend that does not end generations: then nothing is read from the
	// statement's, and CUT_OFF is no reason.
	Generation string
	// Clients are the backend's names of every client it saw the attachment
	// use. A statement that leaves one out does not end the holder, unless it
	// covers it (HostClients), or says UNSURE with a reason: the backend's block is
	// on all of them.
	Clients []string
	// HostClients are those of Clients that used the credential given to this
	// host for this binding, and that the backend saw at one of the host's
	// addresses. A settled statement that says no_client_left covers them and
	// need not name them. A client that was only seen at the address does not
	// belong here: another host may be behind the same one. With the credential,
	// which is one attachment's, binding's and host's, that takes a stolen key.
	HostClients []string
}

// Verify returns the statement in signed if a plugin of the cell whose CA is
// in roots signed it, and it is about want. It may say UNSURE: Judge knows
// that this is no release.
func Verify(signed *corev1alpha1.SignedStatement, roots *x509.CertPool, now time.Time, want Holder) (*corev1alpha1.ReleaseStatement, error) {
	if roots == nil {
		// x509 would take the system's.
		return nil, errors.New("no CA is known for the cell of the attachment's host")
	}
	if n := proto.Size(signed); n > maxSize {
		return nil, fmt.Errorf("it has %d bytes; at most %d are allowed", n, maxSize)
	}
	leaf, err := signer(signed.GetCertificateChain(), roots, now)
	if err != nil {
		return nil, err
	}
	algorithm := x509.PureEd25519
	if _, ok := leaf.PublicKey.(*ecdsa.PublicKey); ok {
		algorithm = x509.ECDSAWithSHA256
	}
	if err := leaf.CheckSignature(algorithm, signedBytes(signed.GetStatement()), signed.GetSignature()); err != nil {
		return nil, fmt.Errorf("its signature: %w", err)
	}
	st := &corev1alpha1.ReleaseStatement{}
	if err := proto.Unmarshal(signed.GetStatement(), st); err != nil {
		return nil, fmt.Errorf("decoding it: %w", err)
	}
	if err := validate(st); err != nil {
		return nil, err
	}
	if host := st.GetHost().GetName(); leaf.Subject.CommonName != UserPrefix+host {
		return nil, fmt.Errorf("%q signed it for host %q", leaf.Subject.CommonName, host)
	}
	if err := about(st, want); err != nil {
		return nil, err
	}
	return st, nil
}

// Judge finds the statement about want among signed. It returns it if the
// holder is released by it. Otherwise the error is the ERI answer:
// RELEASE_UNSURE if one is about want and says UNSURE, whatever else another
// says, and RELEASE_REQUIRED if none is, saying what is wrong with each. A
// backend that ends generations goes by Reason then.
func Judge(signed []*corev1alpha1.SignedStatement, roots *x509.CertPool, now time.Time, want Holder) (*corev1alpha1.ReleaseStatement, error) {
	found, unsure, wrong := verifyAll(signed, roots, now, want)
	if len(unsure) > 0 {
		return nil, eristatus.ReleaseUnsure("host %s let go of attachment %s, but not every write is known to have arrived", want.HostName, want.AttachmentID)
	}
	if found == nil {
		why := errors.Join(wrong...)
		if why == nil {
			why = errors.New("there is no statement of its host")
		}
		return nil, eristatus.ReleaseRequired("attachment %s is held by host %s (%s), which did not release it: %v", want.AttachmentID, want.HostName, want.HostUID, why)
	}
	return found, nil
}

// verifyAll verifies signed: found is a statement about want that releases it, unsure
// are those that say UNSURE, and wrong is what is wrong with the others.
func verifyAll(signed []*corev1alpha1.SignedStatement, roots *x509.CertPool, now time.Time, want Holder) (found *corev1alpha1.ReleaseStatement, unsure []*corev1alpha1.ReleaseStatement, wrong []error) {
	for i, s := range signed {
		st, err := Verify(s, roots, now, want)
		if err != nil {
			wrong = append(wrong, fmt.Errorf("statement %d: %w", i+1, err))
			continue
		}
		if st.GetOutcome() == corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE {
			unsure = append(unsure, st)
			continue
		}
		found = st
	}
	return found, unsure, wrong
}

// Reason is what a RELEASE_UNSURE of Judge rests on. For GENERATION_OVER every backend
// releases the attachment once it cut its clients off. CUT_OFF is only for one that
// ends generations (Holder.Generation), if the generation has ended
// already. Unspecified means that only a Fence ends the holder: a statement that
// says UNSURE gives no reason. Whether it is settled does not matter. Of several,
// one from after a restart goes before one that says CUT_OFF.
func Reason(signed []*corev1alpha1.SignedStatement, roots *x509.CertPool, now time.Time, want Holder) corev1alpha1.UnsureReason {
	why := corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED
	_, unsure, _ := verifyAll(signed, roots, now, want)
	for _, st := range unsure {
		switch r := reason(st, want); r {
		case corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED:
			return r
		case corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER:
			why = r
		case corev1alpha1.UnsureReason_UNSURE_REASON_CUT_OFF:
			if why == corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED {
				why = r
			}
		}
	}
	return why
}

// reason is why st says UNSURE, as far as a backend goes by it.
func reason(st *corev1alpha1.ReleaseStatement, want Holder) corev1alpha1.UnsureReason {
	if want.Generation == "" && st.GetUnsureReason() == corev1alpha1.UnsureReason_UNSURE_REASON_CUT_OFF {
		return corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED
	}
	return st.GetUnsureReason()
}

// Late is what signed say of want, a holder that a Fence already ended.
//
// outcome is the word of the statements that name or cover every client of want:
// UNSURE if one says so, unspecified if there is none. gone are the clients that
// need no exclusion any longer, sorted: those that settled statements name, also
// one that leaves out others, and those that they cover (Holder.HostClients).
//
// The host chose the names in gone freely. The backend ends only what it keeps
// against these clients for want's attachment. What it keeps for another
// attachment stays, and so does a fence of the whole host, also if it is against
// a client of the same name.
func Late(signed []*corev1alpha1.SignedStatement, roots *x509.CertPool, now time.Time, want Holder) (outcome corev1alpha1.ReleaseOutcome, gone []string) {
	some := want
	some.Clients = nil
	for _, s := range signed {
		st, err := Verify(s, roots, now, some)
		if err != nil {
			continue
		}
		if st.GetSettled() {
			gone = append(gone, st.GetClients()...)
			if st.GetNoClientLeft() {
				gone = append(gone, want.HostClients...)
			}
		}
		if outcome != corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE && about(st, want) == nil {
			outcome = st.GetOutcome()
		}
	}
	slices.Sort(gone)
	return outcome, slices.Compact(gone)
}

// Encode returns signed as text, for an annotation.
func Encode(signed *corev1alpha1.SignedStatement) (string, error) {
	raw, err := proto.Marshal(signed)
	if err != nil {
		return "", err
	}
	if len(raw) > maxSize {
		return "", fmt.Errorf("the signed release statement has %d bytes; at most %d are allowed", len(raw), maxSize)
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

// Decode is the reverse of Encode. It verifies nothing.
func Decode(text string) (*corev1alpha1.SignedStatement, error) {
	if len(text) > MaxEncoded {
		return nil, fmt.Errorf("an encoded release statement of %d bytes; at most %d are allowed", len(text), MaxEncoded)
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(text)
	if err != nil {
		return nil, fmt.Errorf("decoding a release statement: %w", err)
	}
	signed := &corev1alpha1.SignedStatement{}
	if err := proto.Unmarshal(raw, signed); err != nil {
		return nil, fmt.Errorf("decoding a release statement: %w", err)
	}
	return signed, nil
}

func signedBytes(statement []byte) []byte {
	return append([]byte(domain), statement...)
}

// signer returns the leaf of chain if it is a plugin's certificate, valid now
// under roots.
func signer(chain [][]byte, roots *x509.CertPool, now time.Time) (*x509.Certificate, error) {
	if len(chain) == 0 {
		return nil, errors.New("it has no certificate")
	}
	leaf, err := x509.ParseCertificate(chain[0])
	if err != nil {
		return nil, fmt.Errorf("its certificate: %w", err)
	}
	between := x509.NewCertPool()
	for _, der := range chain[1:] {
		c, err := x509.ParseCertificate(der)
		if err != nil {
			return nil, fmt.Errorf("its certificate chain: %w", err)
		}
		between.AddCert(c)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: between, CurrentTime: now, KeyUsages: []x509.ExtKeyUsage{KeyUsage}}); err != nil {
		return nil, fmt.Errorf("its certificate: %w", err)
	}
	return leaf, isPlugin(leaf)
}

// isPlugin checks the identity in a certificate: a plugin's, and nothing
// else's.
func isPlugin(c *x509.Certificate) error {
	host := len(c.Subject.CommonName) > len(UserPrefix) && c.Subject.CommonName[:len(UserPrefix)] == UserPrefix
	switch {
	case !host || !slices.Equal(c.Subject.Organization, []string{Group}):
		return fmt.Errorf("the certificate of %q in %q is not a volume plugin's", c.Subject.CommonName, c.Subject.Organization)
	case !slices.Equal(c.ExtKeyUsage, []x509.ExtKeyUsage{KeyUsage}) || len(c.UnknownExtKeyUsage) > 0:
		// Without a list, any use of it is valid.
		return fmt.Errorf("the certificate of %q is not one for signing statements only", c.Subject.CommonName)
	}
	switch c.PublicKey.(type) {
	case *ecdsa.PublicKey, ed25519.PublicKey:
		return nil
	}
	return fmt.Errorf("the certificate of %q has a %T; statements are signed with ECDSA or Ed25519", c.Subject.CommonName, c.PublicKey)
}

// validate checks what every statement must have, whomever it is for.
func validate(st *corev1alpha1.ReleaseStatement) error {
	switch {
	case st.GetVolumeId() == "" || st.GetAttachmentId() == "" || st.GetEpoch() < 1 || st.GetBindingRevision() < 1 ||
		st.GetHost().GetName() == "" || st.GetHost().GetUid() == "":
		return errors.New("a release statement names a volume, an attachment, an epoch, a binding revision and a host incarnation")
	case len(st.ProtoReflect().GetUnknown())+len(st.GetHost().ProtoReflect().GetUnknown()) > 0:
		return errors.New("the release statement has fields this version does not know")
	case slices.Contains(st.GetClients(), ""):
		return errors.New("the release statement names a client without a name")
	}
	if why := st.GetUnsureReason(); why != corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED && st.GetOutcome() != corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE {
		return fmt.Errorf("the release statement says %v, and %v as why it is unsure", st.GetOutcome(), why)
	}
	switch outcome := st.GetOutcome(); outcome {
	case corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE:
		if _, known := corev1alpha1.UnsureReason_name[int32(st.GetUnsureReason())]; !known {
			return fmt.Errorf("the release statement gives a reason this version does not know: %v", st.GetUnsureReason())
		}
		return nil
	case corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED, corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED:
		if !st.GetSettled() {
			return fmt.Errorf("the release statement says %v, but not that every request was answered", outcome)
		}
		if outcome == corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED && (len(st.GetClients()) > 0 || st.GetNoClientLeft()) {
			return errors.New("the release statement speaks of clients of an attachment that was never staged")
		}
		return nil
	}
	return fmt.Errorf("the release statement has outcome %v", st.GetOutcome())
}

// about says how st differs from what the backend has on record.
func about(st *corev1alpha1.ReleaseStatement, want Holder) error {
	// Without settled, the plugin may have lost its record of a client whose
	// device could be written.
	covers := st.GetSettled() && st.GetNoClientLeft()
	blocked := reason(st, want) != corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED
	var missing []string
	for _, c := range want.Clients {
		if blocked || slices.Contains(st.GetClients(), c) || covers && slices.Contains(want.HostClients, c) {
			continue
		}
		missing = append(missing, c)
	}
	switch {
	case st.GetVolumeId() != want.VolumeID || st.GetAttachmentId() != want.AttachmentID || st.GetEpoch() != want.Epoch:
		return fmt.Errorf("it is about attachment %s of volume %s at epoch %d", st.GetAttachmentId(), st.GetVolumeId(), st.GetEpoch())
	case st.GetHost().GetName() != want.HostName || st.GetHost().GetUid() != want.HostUID:
		return fmt.Errorf("it is of host %s (%s)", st.GetHost().GetName(), st.GetHost().GetUid())
	case want.Generation != "" && st.GetHost().GetGeneration() != want.Generation:
		return fmt.Errorf("it is of generation %q of host %s, not %q", st.GetHost().GetGeneration(), want.HostName, want.Generation)
	case st.GetBindingRevision() != want.BindingRevision:
		return fmt.Errorf("it is about binding revision %d, not %d", st.GetBindingRevision(), want.BindingRevision)
	case len(missing) > 0:
		return fmt.Errorf("it does not say that the clients %q are gone", missing)
	}
	return nil
}
