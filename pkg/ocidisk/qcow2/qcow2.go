// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package qcow2 converts the qcow2 disk of an OCI disk artifact (pkg/ocidisk) with
// qemu-img.
//
// The image is untrusted. A qcow2 can name a backing file or an external
// data file: a host path (a provider's keyring), a json: filename
// (another tenant's rbd image) or a URL (nbd, http, ssh), which qemu-img
// would read into the volume. So qemu-img info, which opens neither, must
// report none (Tools.Open), and convert opens the image with "backing": null as a second
// guard (Disk.Convert). A Disk comes only from Open, so nothing is converted that was not
// inspected. The image's file is pinned to the file protocol.
//
// qemu-img runs under CPU-time and address-space limits, without core dumps, with PATH as
// its whole environment, and dies with the process that started it.
package qcow2

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/ectobase/ectobase/pkg/ocidisk"
)

// The limits qemu-img runs under. QEMU advises running qemu-img on an
// untrusted image with CPU-time and address-space limits: a crafted image
// can make it spin or allocate without bound. util-linux's prlimit sets them
// (and disables core dumps) and then execs qemu-img, so they hold from its
// first instruction.
const (
	// inspectCPU and inspectAS bound qemu-img info, which reads only the
	// image's header, and check, which reads its metadata.
	inspectCPU = 30 * time.Second
	inspectAS  = 1 << 30
	// convertAS bounds qemu-img convert, which may also run librbd and
	// librados with their threads and caches.
	convertAS = 4 << 30
)

// convertCPU bounds qemu-img convert's CPU time for a volume of size bytes:
// two minutes, plus a second per 16 MiB the disk can hold (decompressing
// qcow2's compressed clusters at less than 16 MiB/s would be slow even for
// zlib).
func convertCPU(size int64) time.Duration {
	return 2*time.Minute + time.Duration(size/(16<<20))*time.Second
}

// Tools are the binaries, each a name in PATH or a path.
type Tools struct {
	QemuImg string
	// Prlimit is util-linux's.
	Prlimit string
}

// Disk is a qcow2 image that Open found acceptable.
type Disk struct {
	tools Tools
	path  string
	// virtualSize is the size of the disk in it, size that of its volume.
	virtualSize, size int64
}

// Open writes the qcow2 image that disk reads to a file in dir, and inspects it for a
// volume of size bytes: virtualSize is what the artifact's annotation says. dir has to be
// the caller's alone, who removes it.
//
// It refuses an image that is larger than a volume of size bytes can need, that is no
// self-contained, sound qcow2, or that has another virtual size. An
// *ocidisk.SourceError is the image's fault, any other error is not.
func (t Tools) Open(ctx context.Context, disk io.Reader, dir string, virtualSize, size int64) (*Disk, error) {
	f, err := os.OpenFile(filepath.Join(dir, "disk.qcow2"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	limit := ocidisk.MaxQCOW2(size)
	n, err := io.Copy(f, io.LimitReader(disk, limit+1))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	if n > limit {
		return nil, ocidisk.TooLarge("the qcow2 layer is more than %d bytes, more than a %d-byte volume's disk and its metadata can need", limit, size)
	}
	got, err := t.inspect(ctx, source(f.Name()))
	if err != nil {
		return nil, err
	}
	if got > size {
		return nil, ocidisk.TooLarge("the qcow2 disk is %d bytes, larger than the volume's %d", got, size)
	}
	if got != virtualSize {
		return nil, ocidisk.Invalid("the qcow2 disk is %d bytes, its annotation says %d", got, virtualSize)
	}
	return &Disk{tools: t, path: f.Name(), virtualSize: got, size: size}, nil
}

// Target is what a disk is converted into. It has to read as zeros so far.
type Target struct {
	// Options are qemu-img's --target-image-opts. Escape the values with Option.
	Options string
	// OnCancel, if set, runs when the convert is cancelled, before qemu-img is killed.
	OnCancel func()

	file *os.File
}

// File is a raw disk in f, a new, empty file that is open for reading and writing. qemu-img
// gets the open file and not its name, so it writes to no other, whatever becomes of the
// name.
func File(f *os.File) Target { return Target{file: f} }

// Option escapes a qemu option value: a comma is doubled.
func Option(v string) string { return strings.ReplaceAll(v, ",", ",,") }

// Convert writes the disk into to. The disk passed the inspection, so a failure is taken
// for the target's, and another attempt may succeed.
func (d *Disk) Convert(ctx context.Context, to Target) error {
	opts := to.Options
	if to.file != nil {
		fi, err := to.file.Stat()
		if err != nil {
			return err
		}
		if !fi.Mode().IsRegular() || fi.Size() != 0 {
			return fmt.Errorf("%s is no new, empty file", to.file.Name())
		}
		if err := to.file.Truncate(d.virtualSize); err != nil {
			return err
		}
		opts = "driver=raw,file.driver=file,file.filename=/proc/self/fd/3" // the first of ExtraFiles
	}
	_, err := d.tools.run(ctx, convertCPU(d.size), convertAS, to, "convert", "-n", "--target-is-zero", source(d.path), "--target-image-opts", opts)
	return err
}

// source is the json: filename qemu-img opens the image at path with:
// the file protocol, and no backing file whatever the image names. (In
// --image-opts' dotted syntax, backing=null names a node called "null";
// only JSON has the null.)
func source(path string) string {
	b, _ := json.Marshal(map[string]any{
		"driver":  "qcow2",
		"file":    map[string]any{"driver": "file", "filename": path},
		"backing": nil,
	})
	return "json:" + string(b)
}

// info is what qemu-img info --output=json reports that inspect checks.
type info struct {
	Format              string `json:"format"`
	VirtualSize         int64  `json:"virtual-size"`
	Encrypted           bool   `json:"encrypted"`
	BackingFilename     string `json:"backing-filename"`
	FullBackingFilename string `json:"full-backing-filename"`
	BackingFormat       string `json:"backing-filename-format"`
	FormatSpecific      struct {
		Data map[string]json.RawMessage `json:"data"`
	} `json:"format-specific"`
}

// inspect asks qemu-img for the qcow2's virtual size, and refuses a
// disk that is not a self-contained qcow2: one with a backing file, an
// external data file, encryption, marked corrupt, or with metadata that
// qemu-img check finds corrupt.
func (t Tools) inspect(ctx context.Context, src string) (int64, error) {
	out, err := t.run(ctx, inspectCPU, inspectAS, Target{}, "info", "--output=json", src)
	if err != nil {
		return 0, inspectErr(err)
	}
	var i info
	if err := json.Unmarshal(out, &i); err != nil {
		return 0, ocidisk.Invalid("qemu-img info: %w", err)
	}
	data := i.FormatSpecific.Data
	_, dataFile := data["data-file"]
	_, dataFileRaw := data["data-file-raw"]
	switch {
	case i.Format != "qcow2":
		return 0, ocidisk.Invalid("the disk is %q, not qcow2", i.Format)
	case i.BackingFilename != "" || i.FullBackingFilename != "" || i.BackingFormat != "":
		return 0, ocidisk.Invalid("the qcow2 disk has a backing file; a disk artifact must be self-contained")
	case dataFile || dataFileRaw:
		return 0, ocidisk.Invalid("the qcow2 disk has an external data file; a disk artifact must be self-contained")
	case i.Encrypted:
		return 0, ocidisk.Invalid("the qcow2 disk is encrypted")
	case string(data["corrupt"]) == "true":
		return 0, ocidisk.Invalid("the qcow2 disk is marked corrupt")
	case i.VirtualSize <= 0:
		return 0, ocidisk.Invalid("the qcow2 disk has virtual size %d", i.VirtualSize)
	}
	// check reads all the metadata: a disk whose tables point past its end
	// or overlap would otherwise convert, silently, to zeros. Exit status 3
	// is leaked clusters only, which is harmless.
	if _, err := t.run(ctx, inspectCPU, inspectAS, Target{}, "check", "--output=json", src); err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 3 {
			return 0, inspectErr(err)
		}
	}
	return i.VirtualSize, nil
}

// run runs qemu-img with args (command), and returns its output. An error is a
// *cannotRunError when qemu-img (or prlimit) could not be started at all or ctx ended, any
// other when it ran and failed. When ctx ends, qemu-img is killed, after to.OnCancel.
func (t Tools) run(ctx context.Context, cpu time.Duration, as int64, to Target, args ...string) ([]byte, error) {
	cmd := t.command(ctx, cpu, as, args...)
	if to.file != nil {
		cmd.ExtraFiles = []*os.File{to.file}
	}
	if to.OnCancel != nil {
		cmd.Cancel = func() error {
			to.OnCancel()
			return cmd.Process.Kill()
		}
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	wait, err := start(cmd)
	if err == nil {
		err = wait()
	}
	var exit *exec.ExitError
	switch {
	case err == nil:
		return stdout.Bytes(), nil
	case ctx.Err() != nil:
		return nil, &cannotRunError{fmt.Errorf("running qemu-img %s: %w", args[0], ctx.Err())}
	case !errors.As(err, &exit):
		return nil, &cannotRunError{fmt.Errorf("running qemu-img %s: %w", args[0], err)}
	case exit.ExitCode() == 126 || exit.ExitCode() == 127:
		// prlimit could not exec qemu-img.
		return nil, &cannotRunError{fmt.Errorf("running qemu-img %s: %w: %s", args[0], err, firstLine(stderr.Bytes()))}
	default:
		return nil, fmt.Errorf("qemu-img %s: %w: %s", args[0], err, firstLine(stderr.Bytes()))
	}
}

// command is the command that runs qemu-img with args under prlimit with
// the CPU-time and address-space limits, without core dumps, with the
// minimal environment (PATH only, so CEPH_* variables, say, cannot redirect
// it), killed when ctx ends, and when this process dies (SIGKILL as its
// parent-death signal, which survives prlimit's exec; run it with start):
// an orphan would go on parsing an untrusted image, with the volume open.
func (t Tools) command(ctx context.Context, cpu time.Duration, as int64, args ...string) *exec.Cmd {
	argv := append([]string{
		fmt.Sprintf("--cpu=%d", int64(cpu/time.Second)),
		fmt.Sprintf("--as=%d", as),
		"--core=0",
		"--", t.QemuImg,
	}, args...)
	cmd := exec.CommandContext(ctx, t.Prlimit, argv...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	return cmd
}

// start starts cmd from a goroutine locked to its OS thread, and keeps it
// locked until cmd exits; wait returns cmd.Wait's error. The parent-death
// signal fires when the thread that forked the child exits, not the
// process: Go ends a thread whenever a goroutine exits locked to it, so a
// child forked on a thread any goroutine may get would die at random. The
// pinned thread exits only with the process.
func start(cmd *exec.Cmd) (wait func() error, err error) {
	started, done := make(chan error, 1), make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if err := cmd.Start(); err != nil {
			started <- err
			return
		}
		started <- nil
		done <- cmd.Wait()
	}()
	if err := <-started; err != nil {
		return nil, err
	}
	return func() error { return <-done }, nil
}

// cannotRunError: qemu-img could not be started, e.g. a missing binary, or
// was cancelled. It is the provider's problem, not the source's.
type cannotRunError struct{ err error }

func (e *cannotRunError) Error() string { return e.err.Error() }
func (e *cannotRunError) Unwrap() error { return e.err }

// inspectErr classifies a failed inspection: SOURCE_INVALID, unless
// qemu-img could not run.
func inspectErr(err error) error {
	var cr *cannotRunError
	if errors.As(err, &cr) {
		return err
	}
	return ocidisk.Invalid("%w", err)
}

// firstLine is the first line of qemu-img's stderr, at most 512 bytes: it
// goes into the volume's message.
func firstLine(b []byte) string {
	b = bytes.TrimSpace(b)
	if i := bytes.IndexByte(b, '\n'); i >= 0 {
		b = b[:i]
	}
	if len(b) > 512 {
		b = b[:512]
	}
	return string(b)
}
