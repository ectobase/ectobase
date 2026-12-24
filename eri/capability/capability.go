// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package capability parses an ERI endpoint's Identity capabilities into
// what a network plugin offers: its name (the Identity's provider), its
// device kinds (eri.ectobase.dev/device-kinds), its capacity
// (eri.ectobase.dev/capacity) and every other capability as a typed
// attribute. A value may carry a type prefix, "int:", "bool:" or
// "version:"; without one it is a string (identity.proto documents it).
package capability

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

const (
	// DeviceKinds lists, comma-separated, the DeviceKind names an endpoint
	// plumbs or consumes, e.g. "DEVICE_KIND_TAP".
	DeviceKinds = "eri.ectobase.dev/device-kinds"
	// Capacity is how many NICs a network plugin takes on its host: a
	// non-negative int ("int:" optional); absent or 0 is unlimited.
	Capacity = "eri.ectobase.dev/capacity"
	// LiveMigration is "true" when a MachineRuntime supports PrepareMigration,
	// Migrate, CancelMigration and Promote across hosts.
	LiveMigration = "eri.ectobase.dev/live-migration"
	// MigrationGroup is an opaque key two MachineRuntimes share when live
	// migration between them is supported.
	MigrationGroup = "eri.ectobase.dev/migration-group"
	// MigrationDurableCancellation is "true" when a MachineRuntime keeps its
	// migration attempts durably: a cancelled attempt's tombstone, and every
	// attempt's terminal state, persist before they are answered and
	// survive restarts (MachineRuntime.CancelMigration).
	MigrationDurableCancellation = "eri.ectobase.dev/migration-durable-cancellation"
	// MigrationPausedReceive is "true" when a MachineRuntime receives a
	// migration paused: the received guest executes nothing until an explicit
	// MachineRuntime.Promote of its attempt and epoch, and the runtime reports
	// the receive (Machine.receive; MachineRuntime.Promote). A provider
	// advertises it only for a VMM version its integration tests are pinned
	// to.
	MigrationPausedReceive = "eri.ectobase.dev/migration-paused-receive"
	// VolumeWriterHandoff is "true" when a VolumeRuntime, its VolumePlugins
	// and MachineRuntime.Promote together implement a live migration's
	// writer handoff (design §4.24): at most one holder with effective
	// write authority per volume, and a previous holder never regains it.
	// Any other value, or none, is false: its volumes never migrate live.
	VolumeWriterHandoff = "eri.ectobase.dev/volume-writer-handoff"
	// Delegation is "true" when a VolumeRuntime or NetworkRuntime implements
	// Delegate and every rule of core.Delegation; of a VolumeRuntime it also
	// says that a fenced or released attachment can no longer write. Any
	// other value, or none, is false: no Machine with a volume or network of
	// it is delegated to a cell.
	Delegation = "eri.ectobase.dev/delegation"
	// GenerationFencing is "true" when a VolumeRuntime or NetworkRuntime ends the
	// generation of a lost host as a whole (core.HostIncarnation). Any other
	// value, or none, is false: it ignores generations, FenceRequest.lost_hosts
	// and cell_lost.
	GenerationFencing = "eri.ectobase.dev/generation-fencing"
	// ExclusionGuarantee is "true" when the endpoint's provider gives an
	// exclusion guarantee for the holders it serves (a MachineRuntime with
	// execution fencing): its per-host report then declares Provided and
	// needs FenceIntegrityHealthy. Any other value, or none, declares
	// NotProvided (design §4.26; additive).
	ExclusionGuarantee = "eri.ectobase.dev/exclusion-guarantee"
	// SafeRetry lists, comma-separated, the operations of an endpoint whose
	// repeat may resolve an earlier call of the same identity left without
	// an answer, and whose delayed copies never undo a later release
	// (identity.proto documents the promise and each operation's identity):
	// SafeRetryCreateMachine, SafeRetryUpdatePower, SafeRetryAttachInterface
	// and SafeRetryAttachVolume on a MachineRuntime, SafeRetryAttach on a
	// NetworkPlugin, SafeRetryStage on a VolumePlugin.
	SafeRetry = "eri.ectobase.dev/safe-retry"
	// AddressFencing is "true" when a NetworkRuntime fences a lost host by
	// its storage-network addresses, and assesses hosts by them. Any other
	// value, or none, is false.
	AddressFencing = "eri.ectobase.dev/address-fencing"
	// SubjectFencing is "true" when OK to a NetworkRuntime's Fence says that no
	// attachment of the subject up to the epoch has a way into the network any
	// more, on whatever host it is, without a host being named. Any other value,
	// or none, is false.
	SubjectFencing = "eri.ectobase.dev/subject-fencing"
	// VolumeDrivers lists, comma-separated, the VolumeConnection drivers an
	// endpoint publishes (a VolumeRuntime) or consumes (a VolumePlugin, a
	// MachineRuntime), e.g. "ceph-rbd".
	VolumeDrivers = "eri.ectobase.dev/volume-drivers"
	// VolumeSources lists, comma-separated, the volume sources a
	// VolumeRuntime imports, e.g. "oci-disk".
	VolumeSources = "eri.ectobase.dev/volume-sources"
	// MaxAttributes bounds a plugin's attributes.
	MaxAttributes = 32
	// MaxValueLength bounds a string or version attribute.
	MaxValueLength = 64
	// MaxNameLength bounds a plugin name: it is also a label value.
	MaxNameLength = 63
	// MaxKeyLength bounds an attribute key, as ValidKey checks it: a
	// 253-character prefix, a slash and a 63-character name.
	MaxKeyLength = 253 + 1 + 63
)

// Value is one typed attribute: exactly one field is set.
type Value struct {
	String  *string
	Int     *int64
	Bool    *bool
	Version *string
}

// Typed is the value with its type, e.g. "int:9000" or "string:default".
// It is for display: a string does not round-trip through ParseValue
// ("string:default" parses as the string "string:default").
func (v Value) Typed() string {
	switch {
	case v.Int != nil:
		return "int:" + strconv.FormatInt(*v.Int, 10)
	case v.Bool != nil:
		return "bool:" + strconv.FormatBool(*v.Bool)
	case v.Version != nil:
		return "version:" + *v.Version
	case v.String != nil:
		return "string:" + *v.String
	}
	return "<none>"
}

// Plugin is a network plugin as its Identity describes it.
type Plugin struct {
	// Name is the Identity's provider: the plugin name classes select.
	Name string
	// Attributes are the capabilities but the well-known ones, typed.
	Attributes map[string]Value
	// DeviceKinds are the known kinds it advertises, sorted, without
	// duplicates.
	DeviceKinds []corev1alpha1.DeviceKind
	// Capacity is how many NICs it takes on its host; 0 is unlimited.
	Capacity int64
}

var (
	subdomain = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
	attrName  = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$`)
	// semver is semver.org's regular expression for version 2.0.0.
	semver = regexp.MustCompile(`^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?(?:\+([0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*))?$`)
	// decimal is an int value: decimal digits with an optional '-', no '+'.
	decimal = regexp.MustCompile(`^-?[0-9]+$`)
)

// ValidName checks a plugin name: a DNS-1123 subdomain of at most 63
// characters, so that it is a label value too.
func ValidName(name string) error {
	if name == "" || len(name) > MaxNameLength || !subdomain.MatchString(name) {
		return fmt.Errorf("%q is not a DNS-1123 subdomain of at most %d characters", name, MaxNameLength)
	}
	return nil
}

// ValidKey checks an attribute key: a qualified name, an optional DNS
// subdomain prefix and a slash, then a name of at most 63 characters.
func ValidKey(key string) error {
	prefix, name, hasPrefix := strings.Cut(key, "/")
	if !hasPrefix {
		name, prefix = prefix, ""
	}
	if hasPrefix && (prefix == "" || len(prefix) > 253 || !subdomain.MatchString(prefix)) {
		return fmt.Errorf("%q: the prefix must be a DNS-1123 subdomain", key)
	}
	if name == "" || len(name) > 63 || !attrName.MatchString(name) {
		return fmt.Errorf("%q: the name must be at most 63 alphanumerics, '-', '_' or '.', starting and ending alphanumeric", key)
	}
	return nil
}

// ValidVersion checks a version attribute: semver 2.0.0, at most 64
// characters.
func ValidVersion(v string) error {
	if len(v) > MaxValueLength || !semver.MatchString(v) {
		return fmt.Errorf("%q is not a semantic version", v)
	}
	return nil
}

// ParseValue parses one capability value (see the package comment). An
// unknown prefix is part of a string.
func ParseValue(raw string) (Value, error) {
	if kind, rest, typed := strings.Cut(raw, ":"); typed {
		switch kind {
		case "int":
			n, err := parseInt(rest)
			if err != nil {
				return Value{}, fmt.Errorf("%q is not an int", rest)
			}
			return Value{Int: &n}, nil
		case "bool":
			if rest != "true" && rest != "false" {
				return Value{}, fmt.Errorf("%q is not a bool (true or false)", rest)
			}
			b := rest == "true"
			return Value{Bool: &b}, nil
		case "version":
			if err := ValidVersion(rest); err != nil {
				return Value{}, err
			}
			return Value{Version: &rest}, nil
		}
	}
	if len(raw) > MaxValueLength {
		return Value{}, fmt.Errorf("a string longer than %d characters", MaxValueLength)
	}
	return Value{String: &raw}, nil
}

// parseInt parses an int value: decimal digits with an optional '-'.
func parseInt(s string) (int64, error) {
	if !decimal.MatchString(s) {
		return 0, fmt.Errorf("%q is not a decimal int", s)
	}
	return strconv.ParseInt(s, 10, 64)
}

// ParseDeviceKinds parses a device-kinds capability: the known, concrete
// kinds it names, sorted, without duplicates. Unknown names are skipped.
func ParseDeviceKinds(raw string) []corev1alpha1.DeviceKind {
	var kinds []corev1alpha1.DeviceKind
	for name := range strings.SplitSeq(raw, ",") {
		if v, ok := corev1alpha1.DeviceKind_value[strings.TrimSpace(name)]; ok && v != 0 {
			kinds = append(kinds, corev1alpha1.DeviceKind(v))
		}
	}
	slices.Sort(kinds)
	return slices.Compact(kinds)
}

// DeviceKindNames are the API names of every concrete DeviceKind, in enum
// order: the enum name without its DEVICE_KIND_ prefix (TAP, VHOST_USER,
// VF, VDPA, MACVTAP). The Kubernetes API spells device kinds this way.
var DeviceKindNames = deviceKindNames()

func deviceKindNames() []string {
	var names []string
	for _, v := range slices.Sorted(maps.Values(corev1alpha1.DeviceKind_value)) {
		if v != 0 {
			names = append(names, strings.TrimPrefix(corev1alpha1.DeviceKind(v).String(), "DEVICE_KIND_"))
		}
	}
	return names
}

// ParsePlugin parses a network plugin's GetInfo answer. It fails, and the
// plugin then fails its contract check, when the name is not a valid
// plugin name, no known device kind is advertised, the capacity is not a
// non-negative int, or an attribute's key or value is invalid.
func ParsePlugin(info *identityv1alpha1.GetInfoResponse) (Plugin, error) {
	p := Plugin{Name: info.GetProvider()}
	if err := ValidName(p.Name); err != nil {
		return Plugin{}, fmt.Errorf("provider: %w", err)
	}
	caps := info.GetCapabilities()
	if p.DeviceKinds = ParseDeviceKinds(caps[DeviceKinds]); len(p.DeviceKinds) == 0 {
		return Plugin{}, errors.New("it advertises no known device kind (" + DeviceKinds + ")")
	}
	if raw, ok := caps[Capacity]; ok {
		n, err := parseInt(strings.TrimPrefix(raw, "int:"))
		if err != nil || n < 0 {
			return Plugin{}, fmt.Errorf("%s %q is not a non-negative int", Capacity, raw)
		}
		p.Capacity = n
	}
	for _, key := range slices.Sorted(maps.Keys(caps)) {
		if key == DeviceKinds || key == Capacity || key == SafeRetry {
			continue
		}
		if err := ValidKey(key); err != nil {
			return Plugin{}, fmt.Errorf("capability key %w", err)
		}
		v, err := ParseValue(caps[key])
		if err != nil {
			return Plugin{}, fmt.Errorf("capability %s: %w", key, err)
		}
		if p.Attributes == nil {
			p.Attributes = map[string]Value{}
		}
		p.Attributes[key] = v
	}
	if len(p.Attributes) > MaxAttributes {
		return Plugin{}, fmt.Errorf("%d attributes, more than %d", len(p.Attributes), MaxAttributes)
	}
	return p, nil
}

// LiveMigrationEligible reports whether a MachineRuntime whose capabilities
// are caps may take part in a live migration: it supports live migration,
// cancels its attempts durably, and receives paused. Without durable
// cancellation, a Migrate whose answer was lost could transfer the machine
// after its manager gave the attempt up; without paused receive, a received
// guest could run before its manager promoted it. Such a host is eligible
// for offline migration only.
func LiveMigrationEligible(caps map[string]string) bool {
	return caps[LiveMigration] == "true" && caps[MigrationDurableCancellation] == "true" && caps[MigrationPausedReceive] == "true"
}

// LiveMigrationMissing lists, in a fixed order, the keys of the three
// LiveMigrationEligible needs that caps does not set to "true"; none when
// it is eligible.
func LiveMigrationMissing(caps map[string]string) []string {
	var missing []string
	for _, k := range []string{LiveMigration, MigrationDurableCancellation, MigrationPausedReceive} {
		if caps[k] != "true" {
			missing = append(missing, k)
		}
	}
	return missing
}

// The operations SafeRetry lists: the ERI methods' names.
const (
	SafeRetryCreateMachine   = "CreateMachine"
	SafeRetryUpdatePower     = "UpdatePower"
	SafeRetryAttachInterface = "AttachInterface"
	SafeRetryAttachVolume    = "AttachVolume"
	SafeRetryAttach          = "Attach"
	SafeRetryStage           = "Stage"
)

// SafeRetries reports whether an endpoint whose capabilities are caps
// lists op in SafeRetry: an uncertain call of op is resolved by an OK
// repeat of the same identity, or by a release of it, and a delayed copy
// of it never undoes a later release. An operation not listed is not.
func SafeRetries(caps map[string]string, op string) bool {
	for name := range strings.SplitSeq(caps[SafeRetry], ",") {
		if strings.TrimSpace(name) == op && op != "" {
			return true
		}
	}
	return false
}
