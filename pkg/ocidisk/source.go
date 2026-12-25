// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ocidisk

import (
	"errors"
	"fmt"
	"io"
	"net/http"

	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry/remote/errcode"

	"github.com/ectobase/ectobase/eri/eristatus"
)

// SourceError is an import failure caused by the source: the volume FAILS, and no
// other attempt can help. Reason is its ERI reason: SOURCE_TOO_LARGE, SOURCE_INVALID
// for a source that was read and is no acceptable disk, or none for a source that could
// not be pulled.
type SourceError struct {
	Reason string
	Err    error
}

func (e *SourceError) Error() string { return e.Err.Error() }
func (e *SourceError) Unwrap() error { return e.Err }

// Invalid is a source that is no acceptable disk: malformed, truncated, unsafe (a qcow2
// with a backing or data file, encrypted, marked corrupt), or inconsistent with its
// annotation. SOURCE_INVALID.
func Invalid(format string, args ...any) error {
	return &SourceError{Reason: eristatus.ReasonSourceInvalid, Err: fmt.Errorf(format, args...)}
}

// TooLarge is a source that its volume cannot hold. SOURCE_TOO_LARGE.
func TooLarge(format string, args ...any) error {
	return &SourceError{Reason: eristatus.ReasonSourceTooLarge, Err: fmt.Errorf(format, args...)}
}

// SourceFailure is what an error of Resolve, Open or the disk it returns means for the
// volume: a failure to pull the source, or, when the artifact itself is at fault
// (ErrInvalid), SOURCE_INVALID. A failure of the network or of the registry's service
// (ErrTransport) is no answer about the source: it stays what it is, a transient error,
// which the caller tries again and has to bound.
func SourceFailure(err error) error {
	if errors.Is(err, ErrTransport) {
		return err
	}
	if errors.Is(err, ErrInvalid) {
		return &SourceError{Reason: eristatus.ReasonSourceInvalid, Err: err}
	}
	return &SourceError{Err: err}
}

// SourceReader is r with its read errors as SourceFailure has them.
func SourceReader(r io.Reader) io.Reader { return sourceReader{r} }

type sourceReader struct{ r io.Reader }

func (s sourceReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if err != nil && err != io.EOF {
		err = SourceFailure(err)
	}
	return n, err
}

// PublicError is what a volume's message says of an import's failure. The
// tenant names the source, and may name any URL, an internal service's
// too: so of a source that could not be pulled, or of a network failure,
// the message says what went wrong, never what the other end answered (its
// status, headers, body, content type or sizes), which would make the
// provider an oracle of what it can reach. The log has the details. Of an
// ectobase disk artifact that is no acceptable disk, and of the provider's
// own failures, it says all.
func PublicError(err error) string {
	var se *SourceError
	var er *errcode.ErrorResponse
	switch {
	case errors.Is(err, ErrNotAllowed), errors.Is(err, ErrStalled), errors.Is(err, ErrTooSlow):
		return err.Error()
	case errors.Is(err, ErrTransport):
		return "the registry could not be reached, or the download was cut off"
	case !errors.As(err, &se) || se.Reason != "":
		return err.Error()
	case errors.Is(err, ErrNotDisk):
		return "it is not an ectobase disk artifact"
	case errors.Is(err, errdef.ErrNotFound):
		return "the registry has no such artifact"
	case errors.As(err, &er) && (er.StatusCode == http.StatusUnauthorized || er.StatusCode == http.StatusForbidden):
		return "the registry refused access"
	default:
		return "it could not be pulled"
	}
}

// MaxQCOW2 bounds the qcow2 image of a volume of size bytes. A qcow2
// holds at most the disk's data plus its metadata. The metadata is at most
// an L2 entry (16 bytes with extended L2) and a refcount entry (up to 8
// bytes) per cluster, that is 24 bytes per cluster: with the smallest
// cluster, 512 bytes, under size/21. Allowed: size + size/16 + 64 MiB, the
// constant covering the header, the L1 and refcount tables, and small
// images. An image beyond it is SOURCE_TOO_LARGE.
func MaxQCOW2(size int64) int64 { return size + size/16 + 64<<20 }

// MaxLayer bounds the layer of a volume of size bytes, compressed or
// not: a qcow2 of it at its largest (MaxQCOW2), plus 1/64 for the
// framing of incompressible data (gzip and zstd add far less). A raw disk
// is at most size bytes.
//
// A download reads the layer up to its descriptor's size, and no further; but that size
// is the tenant's, and bytes that decompress to nothing (zstd skippable frames, empty
// gzip members) never idle. So whoever imports checks Artifact.Layer.Size against it.
func MaxLayer(size int64) int64 { return MaxQCOW2(size) + MaxQCOW2(size)/64 }

// writeChunk is how much of a raw disk is written at once: one RBD object.
const writeChunk = 4 << 20

// WriteRaw streams a raw disk into dst, which reads as zeros so far, and skips zero
// chunks. A disk that is not virtualSize bytes long is SOURCE_INVALID, and nothing is
// written past virtualSize.
func WriteRaw(dst io.WriterAt, disk io.Reader, virtualSize int64) error {
	buf := make([]byte, writeChunk)
	var off int64
	for {
		n, rerr := fill(disk, buf)
		if n > 0 {
			if off+int64(n) > virtualSize {
				return Invalid("the raw disk is longer than its annotated %d bytes", virtualSize)
			}
			if !allZero(buf[:n]) {
				if _, err := dst.WriteAt(buf[:n], off); err != nil {
					return fmt.Errorf("writing the image at %d: %w", off, err)
				}
			}
			off += int64(n)
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return rerr
		}
	}
	if off != virtualSize {
		return Invalid("the raw disk is %d bytes, its annotation says %d", off, virtualSize)
	}
	return nil
}

// fill reads from r until buf is full or r ends. Unlike io.ReadFull, it
// returns io.EOF only for r's own clean end, never for r's errors.
func fill(r io.Reader, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		m, err := r.Read(buf[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}
