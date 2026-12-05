// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package socket holds ERI's endpoint conventions: node services listen on
// host-local unix sockets ("unix:///run/ectobase/<provider>.sock"), backend
// services on TCP ("tcp://host:port").
package socket

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/url"
	"os"
	"path"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Listen listens on endpoint. A leftover unix socket file is removed first.
func Listen(endpoint string) (net.Listener, error) {
	network, address, err := parse(endpoint)
	if err != nil {
		return nil, err
	}
	if network == "unix" {
		if err := os.Remove(address); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("removing stale socket %s: %w", address, err)
		}
	}
	return net.Listen(network, address)
}

// Dial returns a gRPC client for endpoint. Unix sockets are host-local and use
// no transport security; TCP endpoints must be given credentials in opts.
func Dial(endpoint string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	network, address, err := parse(endpoint)
	if err != nil {
		return nil, err
	}
	target := "dns:///" + address
	if network == "unix" {
		target = "unix://" + address
		opts = append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)
	}
	return grpc.NewClient(target, opts...)
}

func parse(endpoint string) (network, address string, err error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", "", fmt.Errorf("parsing endpoint %q: %w", endpoint, err)
	}
	switch u.Scheme {
	case "unix":
		if u.Host != "" || u.Opaque != "" || !path.IsAbs(u.Path) {
			return "", "", fmt.Errorf("endpoint %q: unix endpoints need an absolute path (unix:///abs/path)", endpoint)
		}
		return "unix", u.Path, nil
	case "tcp":
		if u.Host == "" {
			return "", "", fmt.Errorf("endpoint %q: tcp endpoints need host:port", endpoint)
		}
		return "tcp", u.Host, nil
	default:
		return "", "", fmt.Errorf("endpoint %q: scheme must be unix or tcp", endpoint)
	}
}
