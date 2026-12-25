// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qcow2

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/pkg/ocidisk"
	"github.com/ectobase/ectobase/pkg/ocidisk/ocidisktest"
)

const (
	disk   = 1 << 20
	volume = 16 << 20
)

var tools = Tools{QemuImg: "qemu-img", Prlimit: "prlimit"}

// convert opens image for a volume of size volume and converts it into a new file, whose
// content it returns.
func convert(t *testing.T, tools Tools, image io.Reader, virtualSize int64) ([]byte, error) {
	t.Helper()
	d, err := tools.Open(t.Context(), image, t.TempDir(), virtualSize, volume)
	if err != nil {
		return nil, err
	}
	f := newFile(t)
	if err := d.Convert(t.Context(), File(f)); err != nil {
		return nil, err
	}
	return os.ReadFile(f.Name())
}

func newFile(t *testing.T) *os.File {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(t.TempDir(), "disk.raw"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func qcow2Of(t *testing.T, raw []byte) []byte {
	t.Helper()
	return made(t)(ocidisktest.QCOW2(t.Context(), raw))
}

func made(t *testing.T) func([]byte, error) []byte {
	return func(b []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
}

// expectSource checks that err is the image's fault, for reason, and says want.
func expectSource(t *testing.T, err error, reason, want string) {
	t.Helper()
	var se *ocidisk.SourceError
	if !errors.As(err, &se) || se.Reason != reason || !strings.Contains(err.Error(), want) {
		t.Fatalf("got %v; want a SourceError with reason %s that says %q", err, reason, want)
	}
}

func TestConvert(t *testing.T) {
	raw := ocidisktest.Pattern(disk, 1)
	clear(raw[disk/4 : disk/2])
	got, err := convert(t, tools, bytes.NewReader(qcow2Of(t, raw)), disk)
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("the converted disk has %d bytes, and is not the original (%v)", len(got), err)
	}
}

// A disk that names a file outside itself would make qemu-img copy a host file, another
// volume or a network resource into the tenant's volume.
func TestExternalFilesAreRefused(t *testing.T) {
	host := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(host, ocidisktest.Pattern(disk, 51), 0o600); err != nil {
		t.Fatal(err)
	}
	// An nbd backing file must not even be connected to.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	var dialed atomic.Int32
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			dialed.Add(1)
			_ = c.Close()
		}
	}()
	backed := func(name string) []byte { return made(t)(ocidisktest.QCOW2Backed(t.Context(), name, disk)) }
	data := func(raw bool) []byte { return made(t)(ocidisktest.QCOW2DataFile(t.Context(), host, disk, raw)) }
	for name, c := range map[string]struct {
		image []byte
		want  string
	}{
		"a host file as the backing file": {backed(host), "has a backing file"},
		"a json: backing file":            {backed(`json:{"driver":"raw","file":{"driver":"file","filename":"` + host + `"}}`), "has a backing file"},
		"an nbd backing file":             {backed("nbd://" + ln.Addr().String() + "/disk"), "has a backing file"},
		"a raw external data file":        {data(true), "qcow2"},
		"an external data file":           {data(false), "qcow2"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := tools.Open(t.Context(), bytes.NewReader(c.image), t.TempDir(), disk, volume)
			expectSource(t, err, eristatus.ReasonSourceInvalid, c.want)
		})
	}
	if n := dialed.Load(); n > 0 {
		t.Fatalf("the nbd backing file was connected to %d times", n)
	}
}

// The second guard: convert opens no backing file even if the inspection let one pass.
func TestConvertOpensNoBackingFile(t *testing.T) {
	secret := ocidisktest.Pattern(disk, 51)
	host := filepath.Join(t.TempDir(), "secret")
	image := filepath.Join(t.TempDir(), "disk.qcow2")
	if err := os.WriteFile(host, secret, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(image, made(t)(ocidisktest.QCOW2Backed(t.Context(), host, disk)), 0o600); err != nil {
		t.Fatal(err)
	}
	f := newFile(t)
	err := (&Disk{tools: tools, path: image, virtualSize: disk, size: volume}).Convert(t.Context(), File(f))
	got, rerr := os.ReadFile(f.Name())
	if rerr != nil || bytes.Contains(got, secret[:4096]) {
		t.Fatalf("the volume holds the host file's bytes (convert: %v, read: %v)", err, rerr)
	}
}

func TestUnsoundImagesAreRefused(t *testing.T) {
	good := qcow2Of(t, ocidisktest.Pattern(disk, 53))
	for name, c := range map[string]struct {
		image        []byte
		virtualSize  int64
		reason, want string
	}{
		"malformed": {ocidisktest.Pattern(disk, 54), disk, eristatus.ReasonSourceInvalid, "qemu-img info"},
		// Its header and tables are intact, so info passes, but its L2 entries point past
		// its end: convert would read zeros.
		"truncated":      {good[:len(good)/2], disk, eristatus.ReasonSourceInvalid, "qemu-img check"},
		"another size":   {good, 2 * disk, eristatus.ReasonSourceInvalid, "its annotation says 2097152"},
		"encrypted":      {made(t)(ocidisktest.QCOW2Encrypted(t.Context(), disk)), disk, eristatus.ReasonSourceInvalid, "encrypted"},
		"marked corrupt": {ocidisktest.MarkCorrupt(good), disk, eristatus.ReasonSourceInvalid, "marked corrupt"},
		"too large":      {made(t)(ocidisktest.QCOW2Sparse(t.Context(), 2*volume)), disk, eristatus.ReasonSourceTooLarge, "the qcow2 disk is 33554432 bytes"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := tools.Open(t.Context(), bytes.NewReader(c.image), t.TempDir(), c.virtualSize, volume)
			expectSource(t, err, c.reason, c.want)
		})
	}
}

// zeros reads as n zeros.
func zeros(n int64) io.Reader { return io.LimitReader(zeroReader{}, n) }

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) { clear(p); return len(p), nil }

// An image padded far past what its volume can need is refused, before it fills the disk.
func TestImageIsBounded(t *testing.T) {
	image, dir := qcow2Of(t, ocidisktest.Pattern(disk, 56)), t.TempDir()
	const small = disk
	bound := ocidisk.MaxQCOW2(small)
	_, err := tools.Open(t.Context(), io.MultiReader(bytes.NewReader(image), zeros(1<<40)), dir, disk, small)
	expectSource(t, err, eristatus.ReasonSourceTooLarge, "the qcow2 layer is more than")
	if fi, err := os.Stat(filepath.Join(dir, "disk.qcow2")); err != nil || fi.Size() > bound+1 {
		t.Fatalf("the image took %v bytes, more than %d (%v)", fi, bound, err)
	}
	if _, err := tools.Open(t.Context(), io.MultiReader(bytes.NewReader(image), zeros(bound-int64(len(image)))), t.TempDir(), disk, small); err != nil {
		t.Fatalf("an image at the bound: %v", err)
	}
}

// wrapper returns a qemu-img that runs script (sh, with the
// arguments in "$@") and then the real qemu-img.
func wrapper(t *testing.T, script string) Tools {
	t.Helper()
	real, err := exec.LookPath("qemu-img")
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "qemu-img")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+script+"\nexec "+real+` "$@"`+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return Tools{QemuImg: p, Prlimit: "prlimit"}
}

// A failure that is not the image's is no SourceError: another attempt may succeed.
func TestFailuresOfTheProvider(t *testing.T) {
	image := qcow2Of(t, ocidisktest.Pattern(disk, 57))
	for name, tools := range map[string]Tools{
		"a missing qemu-img": {QemuImg: filepath.Join(t.TempDir(), "no-qemu-img"), Prlimit: "prlimit"},
		"a missing prlimit":  {QemuImg: "qemu-img", Prlimit: filepath.Join(t.TempDir(), "no-prlimit")},
		"a failing convert":  wrapper(t, `[ "$1" = convert ] && { echo convert broke >&2; exit 1; }`),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := convert(t, tools, bytes.NewReader(image), disk)
			var se *ocidisk.SourceError
			if err == nil || errors.As(err, &se) || !strings.Contains(err.Error(), "qemu-img") {
				t.Fatalf("got %v, want an error of qemu-img that is not the source's", err)
			}
		})
	}
}

// qemu-img parses an untrusted image, so each run has CPU-time and address-space limits,
// no core dumps, and PATH as its only variable: CEPH_ARGS and the like cannot redirect it.
func TestLimitsAndEnvironment(t *testing.T) {
	t.Setenv("CEPH_ARGS", "--keyring=/nonexistent")
	t.Setenv("ECTOBASE_TEST_SENTINEL", "1")
	out := t.TempDir()
	tools := wrapper(t, `{ ulimit -t; ulimit -v; ulimit -c; } > "`+out+`/limits-$1"; tr '\0' '\n' < /proc/$$/environ > "`+out+`/env-$1"`)
	if _, err := convert(t, tools, bytes.NewReader(qcow2Of(t, ocidisktest.Pattern(disk, 52))), disk); err != nil {
		t.Fatal(err)
	}
	read := func(name string) []string {
		b, err := os.ReadFile(filepath.Join(out, name))
		if err != nil {
			t.Fatal(err)
		}
		return strings.Fields(string(b))
	}
	for step, want := range map[string]string{"info": "30 1048576 0", "check": "30 1048576 0", "convert": "121 4194304 0"} {
		if got := strings.Join(read("limits-"+step), " "); got != want {
			t.Errorf("qemu-img %s ran with the limits cpu (s), as, core (KiB) %q, want %q", step, got, want)
		}
		if env := read("env-" + step); len(env) != 1 || env[0] != "PATH="+os.Getenv("PATH") {
			t.Errorf("qemu-img %s ran with the environment %q, want PATH only", step, env)
		}
	}
}

// qemu-img writes to the open file, whatever its name leads to by then, and only to a new
// one: what was in another would stay where the disk has zeros.
func TestFileTarget(t *testing.T) {
	raw := ocidisktest.Pattern(disk, 58)
	d, err := tools.Open(t.Context(), bytes.NewReader(qcow2Of(t, raw)), t.TempDir(), disk, volume)
	if err != nil {
		t.Fatal(err)
	}
	victim := filepath.Join(t.TempDir(), "victim")
	if err := os.WriteFile(victim, []byte("dear to somebody"), 0o600); err != nil {
		t.Fatal(err)
	}
	f := newFile(t)
	if err := errors.Join(os.Rename(f.Name(), f.Name()+".moved"), os.Symlink(victim, f.Name())); err != nil {
		t.Fatal(err)
	}
	if err := d.Convert(t.Context(), File(f)); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(f.Name() + ".moved"); err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("the open file does not have the disk (%v)", err)
	}
	if got, err := os.ReadFile(victim); err != nil || string(got) != "dear to somebody" {
		t.Fatalf("the file that the name leads to: %q, %v", got, err)
	}

	if err := d.Convert(t.Context(), File(f)); err == nil {
		t.Error("a file with content was converted into")
	}
	dev, err := os.OpenFile("/dev/null", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dev.Close() }()
	if err := d.Convert(t.Context(), File(dev)); err == nil {
		t.Error("a device was converted into as a file")
	}
}

// OnCancel runs while qemu-img still does, and a cancelled run is not the image's fault.
func TestCancel(t *testing.T) {
	image := qcow2Of(t, ocidisktest.Pattern(disk, 59))
	pid := filepath.Join(t.TempDir(), "pid")
	slow := wrapper(t, `[ "$1" = convert ] && { echo $$ > "`+pid+`"; exec sleep 600; }`)
	d, err := slow.Open(t.Context(), bytes.NewReader(image), t.TempDir(), disk, volume)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(20*time.Second, cancel)
	go func() {
		for ctx.Err() == nil {
			if fi, err := os.Stat(pid); err == nil && fi.Size() > 0 {
				cancel()
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	alive := false
	to := File(newFile(t))
	to.OnCancel = func() {
		b, _ := os.ReadFile(pid)
		_, err := os.Stat("/proc/" + strings.TrimSpace(string(b)) + "/stat")
		alive = len(b) > 0 && err == nil
	}
	start := time.Now()
	err = d.Convert(ctx, to)
	if !errors.Is(err, context.Canceled) || time.Since(start) > 15*time.Second {
		t.Fatalf("a cancelled convert: %v, after %v", err, time.Since(start))
	}
	if !alive {
		t.Fatal("OnCancel did not run before qemu-img was killed")
	}
	_, err = tools.Open(ctx, bytes.NewReader(image), t.TempDir(), disk, volume)
	var se *ocidisk.SourceError
	if err == nil || errors.As(err, &se) {
		t.Fatalf("a cancelled inspection: %v, want an error that is not the source's", err)
	}
}
