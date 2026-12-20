// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// GroupName is the API group.
const GroupName = "runtime.ectobase.dev"

// SchemeGroupVersion is the internal group version.
var SchemeGroupVersion = schema.GroupVersion{Group: GroupName, Version: kruntime.APIVersionInternal}

func Kind(kind string) schema.GroupKind {
	return SchemeGroupVersion.WithKind(kind).GroupKind()
}

func Resource(resource string) schema.GroupResource {
	return SchemeGroupVersion.WithResource(resource).GroupResource()
}

var (
	SchemeBuilder = kruntime.NewSchemeBuilder(addKnownTypes)
	AddToScheme   = SchemeBuilder.AddToScheme
)

func addKnownTypes(scheme *kruntime.Scheme) error {
	scheme.AddKnownTypes(SchemeGroupVersion,
		&MachineInstance{},
		&MachineInstanceList{},
		&NetworkAttachment{},
		&NetworkAttachmentList{},
		&VolumeAttachment{},
		&VolumeAttachmentList{},
		&Host{},
		&HostList{},
		&Fence{},
		&FenceList{},
		&CellIdentity{},
		&CellIdentityList{},
		&CellConfiguration{},
		&CellConfigurationList{},
		&HostAllocation{},
		&HostAllocationList{},
		&RevokedHostCredential{},
		&RevokedHostCredentialList{},
		&HostProviderStatus{},
		&HostProviderStatusList{},
	)
	return nil
}
