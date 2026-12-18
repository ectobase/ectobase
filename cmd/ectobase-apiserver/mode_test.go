// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import "testing"

func TestParseMode(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want mode
	}{
		{name: "no flags", want: modeCentral},
		{name: "--mode=pool", args: []string{"--mode=pool"}, want: modePool},
		{name: "--mode=cell", args: []string{"--mode=cell"}, want: modeCell},
		{name: "among the apiserver's own flags", args: []string{"--etcd-servers", "x", "--mode", "pool"}, want: modePool},
		{name: "--help", args: []string{"--help"}, want: modeCentral},
		{name: "-h", args: []string{"-h"}, want: modeCentral},
		{name: "after a -- separator", args: []string{"--", "--mode=pool"}, want: modeCentral},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseMode(tt.args)
			if err != nil {
				t.Fatalf("parseMode(%q): %v", tt.args, err)
			}
			if got != tt.want {
				t.Fatalf("parseMode(%q) = %q, want %q", tt.args, got, tt.want)
			}
		})
	}
	for _, bad := range [][]string{{"--mode=all"}, {"--mode=runtime"}, {"--groups=runtime"}} {
		if _, err := parseMode(bad); err == nil {
			t.Errorf("parseMode(%q) accepted a mode it must reject", bad)
		}
	}
}
