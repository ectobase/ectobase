// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package applyutil

import (
	"encoding/json"
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestLabelSelector(t *testing.T) {
	if LabelSelector(nil) != nil {
		t.Fatal("nil selector must map to nil")
	}

	in := &metav1.LabelSelector{
		MatchLabels: map[string]string{"zone": "a"},
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{Key: "tier", Operator: metav1.LabelSelectorOpIn, Values: []string{"gold", "silver"}},
			{Key: "spare", Operator: metav1.LabelSelectorOpDoesNotExist},
		},
	}
	raw, err := json.Marshal(LabelSelector(in))
	if err != nil {
		t.Fatal(err)
	}
	out := &metav1.LabelSelector{}
	if err := json.Unmarshal(raw, out); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", out, in)
	}
}
