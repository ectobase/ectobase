// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

// What a cell reports ends up in objects that central has to be able to write, some of it
// in those of other cells. So each part of it has a limit.

// MaxHostAddresses is how many storage-network addresses a host has at most. Each is
// named in the Fence of a lost host, and that of a lost cell names those of all its hosts.
const MaxHostAddresses = 16

// MaxEndpointLength is how long the endpoint of a live migration's target may be, in
// bytes. Central hands it to the source, whose report repeats it.
const MaxEndpointLength = 512

// MaxReportedMessageLength is how long a message of a cell's report on itself or on an
// instance may be, in bytes. Central repeats it on Machines and instances. The broker cuts
// longer ones.
const MaxReportedMessageLength = 1024

// MaxReportedReasonLength is how long the reason of a condition in such a report may be, in
// bytes. The longest of an honest cell has less than 40.
const MaxReportedReasonLength = 128
