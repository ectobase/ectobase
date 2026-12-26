# Writing a controller: how to read objects

A controller reads from two places. Its cache is filled by watches: a read costs the API server nothing, but may show an older state. A read past the cache (`APIReader`) shows what is stored now.

For each read, take the first of these that fits:

1. **The name is known: Get.** Many names can be derived: the objects of a run are named after the Machine and its epoch, and a report after its host and provider.
2. **From the cache, for what belongs to something: List with an index.** A label selector gives the same objects, but looks at every object of the kind. The indexes that several controllers use are in [`internal/index`](../internal/index/index.go), those of one controller next to it. This is also how an event handler finds the objects to reconcile.
3. **From the cache, for every object: List with `client.UnsafeDisableDeepCopy`**, if they are only counted or added up. They are the cache's own and must not be changed. Without the option, each is copied.
4. **Past the cache: List only to prove that nothing is left**, or that nothing was missed, right before a decision that depends on it. Select by label what is asked for, if every such object has the label. An index of the cache is not possible here: the API server refuses it, except for the few fields that a kind declares as selectable, like a Volume's holder.

What to know about reads past the cache:

- The API server answers a List only once its own cache has caught up with the last write. While much is written this takes far longer than a Get. A selector makes the answer shorter, not the wait.
- Some reads have a fixed order. An entry of a record is written before its grant, for example, so the grants are read before the record. A comment says so where it matters. Do not change such an order, or replace one of its reads by the cache.

Before a pass reads past the cache, the cache can often tell that there is nothing to do. That is safe if whatever changes the answer also brings the next pass.

A List with no index and no selector needs a reason: it means every object, or there are only a few, like cells, pools and classes.
