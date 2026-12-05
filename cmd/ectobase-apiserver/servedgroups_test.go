// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import "testing"

func TestServedGroups(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "no flags", want: "all"},
		{name: "--groups=runtime", args: []string{"--groups=runtime"}, want: "runtime"},
		{name: "among the apiserver's own flags", args: []string{"--etcd-servers", "x", "--groups", "runtime"}, want: "runtime"},
		{name: "--help", args: []string{"--help"}, want: "all"},
		{name: "-h", args: []string{"-h"}, want: "all"},
		{name: "after a -- separator", args: []string{"--", "--groups=runtime"}, want: "all"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := servedGroups(tt.args)
			if err != nil {
				t.Fatalf("servedGroups(%q): %v", tt.args, err)
			}
			if got != tt.want {
				t.Fatalf("servedGroups(%q) = %q, want %q", tt.args, got, tt.want)
			}
		})
	}
}
