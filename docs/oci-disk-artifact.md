# The ectobase OCI disk artifact

Status: normative for every VolumeRuntime that advertises `oci-disk` in its
`eri.ectobase.dev/volume-sources` capability.

A Volume can be created pre-populated from an OCI artifact that holds one
disk image (`Volume.spec.source.image.reference`). This document defines that
artifact. It is ectobase's own format; it is not KubeVirt's containerDisk.

## Artifact

- **Manifest:** a standard OCI image manifest
  (`application/vnd.oci.image.manifest.v1+json`) with
  `artifactType: application/vnd.ectobase.disk.v1`.
- **Config:** none, or the OCI empty descriptor
  (`application/vnd.oci.empty.v1+json`, digest
  `sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a`,
  size 2).
- **Index:** a reference may resolve to an OCI image index. The backend then
  uses the one manifest in it whose `artifactType` is
  `application/vnd.ectobase.disk.v1`, and fails the import if there is none or
  more than one.
- **Layers:** exactly one, the disk, with one of these media types:

  | Media type | Content |
  |---|---|
  | `application/vnd.ectobase.disk.v1.raw` | a raw disk image |
  | `application/vnd.ectobase.disk.v1.qcow2` | a qcow2 disk image |
  | `application/vnd.ectobase.disk.v1.raw+gzip` | a raw image, gzip-compressed |
  | `application/vnd.ectobase.disk.v1.raw+zstd` | a raw image, zstd-compressed |
  | `application/vnd.ectobase.disk.v1.qcow2+gzip` | a qcow2 image, gzip-compressed |
  | `application/vnd.ectobase.disk.v1.qcow2+zstd` | a qcow2 image, zstd-compressed |

- **Manifest annotations:**
  - `dev.ectobase.disk.virtual-size` (required): the size, in bytes as a
    decimal integer, of the disk the image expands to: a raw image's length,
    a qcow2 image's virtual size. It lets a backend check that the disk fits
    the Volume before it pulls the layer.
  - `org.opencontainers.image.title` (optional): a human-readable name.

## Import

A backend that imports the artifact into a volume of `size_bytes`:

1. resolves the reference (`OCIImage.reference`; `OCIImage.digest` pins the
   manifest when set), with `OCIImage.registry_auth` when set
2. checks the artifact type, that there is exactly one layer, and its media
   type. A violation is `VOLUME_STATE_FAILED` with a message.
3. checks `dev.ectobase.disk.virtual-size` ≤ `size_bytes`. A larger disk is
   `InvalidArgument` with reason `SOURCE_TOO_LARGE` from `CreateVolume`, or
   `VOLUME_STATE_FAILED` with `VolumeInfo.reason` `SOURCE_TOO_LARGE` when it
   is found out during the import. A missing or unparsable annotation is
   `VOLUME_STATE_FAILED`.
4. pulls the layer, decompressing it as it streams, and writes the disk to
   the start of the volume. Bytes past the disk read as zero.
5. reports `VOLUME_STATE_READY`, or `VOLUME_STATE_FAILED` with a message.

`CreateVolume` is asynchronous and idempotent (ERI `volumeruntime.proto`):
the first call answers `VOLUME_STATE_PROVISIONING`, and later calls with the
same volume, size and source (`reference` and `digest`; credentials may
differ) answer the current state.

On the Volume, the volumepoollet shows the import as `Provisioning` with
`Ready=False/Importing`, then `Available`, or `Failed` with
`Ready=False/SourceTooLarge` or `Ready=False/SourcePullFailed`.

## Example

Push a qcow2 disk with [oras](https://oras.land):

```
oras push --artifact-type application/vnd.ectobase.disk.v1 \
  --annotation dev.ectobase.disk.virtual-size=10737418240 \
  registry.example.com/disks/ubuntu:24.04 \
  disk.qcow2:application/vnd.ectobase.disk.v1.qcow2
```

The manifest it pushes:

```json
{
  "schemaVersion": 2,
  "mediaType": "application/vnd.oci.image.manifest.v1+json",
  "artifactType": "application/vnd.ectobase.disk.v1",
  "config": {
    "mediaType": "application/vnd.oci.empty.v1+json",
    "digest": "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
    "size": 2
  },
  "layers": [{
    "mediaType": "application/vnd.ectobase.disk.v1.qcow2",
    "digest": "sha256:…",
    "size": 734003200,
    "annotations": {"org.opencontainers.image.title": "disk.qcow2"}
  }],
  "annotations": {"dev.ectobase.disk.virtual-size": "10737418240"}
}
```

A Volume that imports it:

```yaml
apiVersion: storage.ectobase.dev/v1alpha1
kind: Volume
metadata: {namespace: tenant-a, name: root}
spec:
  volumeClassRef: {name: standard}
  size: 10Gi
  source:
    image:
      reference: registry.example.com/disks/ubuntu:24.04
      pullSecretRef: {name: regcred}   # a kubernetes.io/dockerconfigjson Secret
```
