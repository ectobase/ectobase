// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package binding

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
)

// Statements are the release statements (runtimev1alpha1.AnnotationReleaseStatement)
// that differ between a volume grant and its next version, by annotation key,
// with the rules that hold for whoever writes them, in the cell and in central:
// one is written once and never changed, about a binding that the grant had, and
// one goes only when its provider has authorized a later binding. None is judged.
func Statements(old, cur *runtimeapi.VolumeAttachment) (added, removed []string, err error) {
	keys := slices.Sorted(maps.Keys(cur.Annotations))
	for key := range old.Annotations {
		if _, ok := cur.Annotations[key]; !ok {
			keys = append(keys, key)
		}
	}
	for _, key := range keys {
		if !strings.HasPrefix(key, runtimev1alpha1.AnnotationReleaseStatement) {
			continue
		}
		was, had := old.Annotations[key]
		is, has := cur.Annotations[key]
		if had && has && was == is {
			continue
		}
		revision, ok := runtimev1alpha1.ReleaseStatementRevision(key)
		switch {
		case !ok:
			return nil, nil, fmt.Errorf("%s names no binding revision", key)
		case had && has:
			return nil, nil, fmt.Errorf("%s does not change once written", key)
		case has && (is == "" || len(is) > statement.MaxEncoded):
			return nil, nil, fmt.Errorf("%s has %d bytes; it has at least one and at most %d", key, len(is), statement.MaxEncoded)
		case has && revision > boundRevision(old):
			return nil, nil, fmt.Errorf("%s is about a binding the grant never had", key)
		case has:
			added = append(added, key)
		case old.Status.Authorization == nil || revision >= old.Status.Authorization.BindingRevision:
			return nil, nil, fmt.Errorf("%s stays until its provider authorized a later binding", key)
		default:
			removed = append(removed, key)
		}
	}
	return added, removed, nil
}

func boundRevision(g *runtimeapi.VolumeAttachment) int64 {
	if g.Status.HostBinding == nil {
		return 0
	}
	return g.Status.HostBinding.Revision
}
