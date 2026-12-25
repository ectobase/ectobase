// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package authn

import (
	"context"
	"crypto/x509"
	"errors"
	"io/fs"
	"sync"
	"time"

	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"
)

// laterCAPoll is how often a LaterCA looks for a file that is not there yet.
const laterCAPoll = time.Second

// LaterCA is a CA bundle in a file that may come later: until it is there,
// nobody is verified against it. From then on it is the generic apiserver's
// own content of a watched file, which goes on with the last good content if
// the file breaks or goes.
type LaterCA struct {
	name, file string

	mu        sync.RWMutex
	content   *dynamiccertificates.DynamicFileCAContent
	listeners []dynamiccertificates.Listener
}

var (
	_ dynamiccertificates.CAContentProvider = &LaterCA{}
	_ dynamiccertificates.ControllerRunner  = &LaterCA{}
)

// NewLaterCA returns the CA bundle in file.
func NewLaterCA(name, file string) *LaterCA {
	c := &LaterCA{name: name, file: file}
	_ = c.load() // Run tries again, and says what is wrong
	return c
}

// load takes the file up if it is there and good.
func (c *LaterCA) load() error {
	if c.current() != nil {
		return nil
	}
	content, err := dynamiccertificates.NewDynamicCAContentFromFile(c.name, c.file)
	if err != nil {
		return err
	}
	c.mu.Lock()
	if c.content != nil { // RunOnce and Run at the same time
		c.mu.Unlock()
		return nil
	}
	c.content = content
	listeners := c.listeners
	c.mu.Unlock()
	for _, l := range listeners {
		content.AddListener(l)
		l.Enqueue()
	}
	return nil
}

func (c *LaterCA) current() *dynamiccertificates.DynamicFileCAContent {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.content
}

// Name identifies the bundle.
func (c *LaterCA) Name() string { return c.name }

// CurrentCABundleContent is the bundle, nil while there is none.
func (c *LaterCA) CurrentCABundleContent() []byte {
	if content := c.current(); content != nil {
		return content.CurrentCABundleContent()
	}
	return nil
}

// VerifyOptions verify against the bundle; false while there is none.
func (c *LaterCA) VerifyOptions() (x509.VerifyOptions, bool) {
	if content := c.current(); content != nil {
		return content.VerifyOptions()
	}
	return x509.VerifyOptions{}, false
}

// AddListener has l told of every change, the first bundle included.
func (c *LaterCA) AddListener(l dynamiccertificates.Listener) {
	c.mu.Lock()
	content := c.content
	c.listeners = append(c.listeners, l)
	c.mu.Unlock()
	if content != nil {
		content.AddListener(l)
	}
}

// RunOnce looks at the file once. A file that is not there is no error.
func (c *LaterCA) RunOnce(ctx context.Context) error {
	switch err := c.load(); {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return err
	}
	return c.current().RunOnce(ctx)
}

// Run waits for the file and then watches it, until ctx ends.
func (c *LaterCA) Run(ctx context.Context, workers int) {
	t := time.NewTicker(laterCAPoll)
	defer t.Stop()
	said := ""
	for err := c.load(); err != nil; err = c.load() {
		if err.Error() != said {
			said = err.Error()
			utilruntime.HandleErrorWithContext(ctx, err, "Waiting for a CA bundle; nobody is verified against it yet", "name", c.name)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
	c.current().Run(ctx, workers)
}
