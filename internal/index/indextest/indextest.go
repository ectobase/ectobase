// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package indextest lets a test give a controller a client without a cache where
// the controller lists by an index.
package indextest

import (
	"context"
	"fmt"
	"slices"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/ectobase/internal/index"
)

// Client is c, whose List answers by the indexes too. It asks c for everything
// else of the List, and picks from the answer. An index that it was not given is
// an error, as in a cache.
func Client(c client.Client, indexes ...index.Index) client.Client {
	return &indexed{Client: c, indexes: indexes}
}

type indexed struct {
	client.Client
	indexes []index.Index
}

func (c *indexed) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	o := client.ListOptions{}
	o.ApplyOptions(opts)
	if o.FieldSelector == nil {
		return c.Client.List(ctx, list, opts...)
	}
	wanted := o.FieldSelector.Requirements()
	o.FieldSelector = nil
	if err := c.Client.List(ctx, list, &o); err != nil {
		return err
	}
	items, err := apimeta.ExtractList(list)
	if err != nil {
		return err
	}
	for _, want := range wanted {
		i := slices.IndexFunc(c.indexes, func(x index.Index) bool { return x.Name == want.Field })
		if i < 0 {
			return fmt.Errorf("index with name %s does not exist", want.Field)
		}
		items = slices.DeleteFunc(items, func(obj runtime.Object) bool {
			return !slices.Contains(c.indexes[i].Of(obj.(client.Object)), want.Value)
		})
	}
	return apimeta.SetList(list, items)
}
