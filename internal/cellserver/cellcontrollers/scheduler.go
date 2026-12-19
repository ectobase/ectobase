// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"fmt"

	"k8s.io/apiserver/pkg/admission"
)

func (p *Plugin) scheduler(a admission.Attributes) error {
	return fmt.Errorf("the cell scheduler writes no %s", what(a))
}
