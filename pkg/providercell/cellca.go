// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providercell

import (
	"bytes"
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/types"
)

// CAs are the CAs of the cells whose hosts a storage backend believes when they
// say that they let go of a volume (eri/statement), each a file of PEM
// certificates by the UID of the cell's ComputeCell in central. They are the
// operator's configuration: nothing a cell writes names or changes one.
//
// It is a flag's value: --cell-ca <uid>=<file>, once per cell.
type CAs struct{ files map[types.UID]string }

// String is part of flag.Value.
func (c *CAs) String() string {
	var out []string
	for _, uid := range slices.Sorted(maps.Keys(c.files)) {
		out = append(out, string(uid)+"="+c.files[uid])
	}
	return strings.Join(out, ",")
}

// Set adds one cell, <uid>=<file>.
func (c *CAs) Set(s string) error {
	uid, file, ok := strings.Cut(s, "=")
	if !ok || uid == "" || file == "" {
		return fmt.Errorf("%q is not <ComputeCell UID>=<file>", s)
	}
	if _, twice := c.files[types.UID(uid)]; twice {
		return fmt.Errorf("cell %s is given twice", uid)
	}
	if c.files == nil {
		c.files = map[types.UID]string{}
	}
	c.files[types.UID(uid)] = file
	return nil
}

// Roots returns the CA of the cell uid. It reads the file at every call, so a
// CA that is replaced needs no restart. A cell that is not configured has none:
// no statement of its hosts counts.
func (c *CAs) Roots(uid types.UID) (*x509.CertPool, error) {
	certs, err := c.read(uid)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(certs) {
		return nil, fmt.Errorf("the CA of cell %s: %s holds no PEM certificate", uid, c.files[uid])
	}
	return pool, nil
}

func (c *CAs) read(uid types.UID) ([]byte, error) {
	file, ok := c.files[uid]
	if !ok {
		return nil, fmt.Errorf("no CA is configured for cell %s (--cell-ca)", uid)
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("the CA of cell %s: %w", uid, err)
	}
	return bytes.TrimSpace(raw), nil
}

// Check reads every file, for a provider's start. Two cells with one CA are
// refused: the hosts of either could speak for the other's.
func (c *CAs) Check() error {
	var errs []error
	seen := map[string]types.UID{}
	for _, uid := range slices.Sorted(maps.Keys(c.files)) {
		if _, err := c.Roots(uid); err != nil {
			errs = append(errs, err)
			continue
		}
		raw, err := c.read(uid)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if other, dup := seen[string(raw)]; dup {
			errs = append(errs, fmt.Errorf("cells %s and %s have the same CA", other, uid))
		}
		seen[string(raw)] = uid
	}
	return errors.Join(errs...)
}
