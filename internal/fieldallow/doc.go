// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package fieldallow holds the field-allowlist helpers of the admission
// plugins that let a restricted writer change only some fields of an
// object: compare the stored object with the allowed fields taken from the
// request against the request, and admit only managed-fields changes on
// the allowed paths.
package fieldallow
