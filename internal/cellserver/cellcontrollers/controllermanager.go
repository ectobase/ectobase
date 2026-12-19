// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"context"
	"fmt"

	"k8s.io/apiserver/pkg/admission"
)

func (p *Plugin) controllerManager(_ context.Context, a admission.Attributes) error {
	return fmt.Errorf("the cell controller manager writes no %s", what(a))
}
