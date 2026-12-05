// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package install

import (
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"

	"github.com/ectobase/ectobase/api/compute"
	"github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// Install registers the compute group (internal + v1alpha1) into a scheme.
func Install(scheme *runtime.Scheme) {
	utilruntime.Must(compute.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
	utilruntime.Must(scheme.SetVersionPriority(v1alpha1.SchemeGroupVersion))
}
