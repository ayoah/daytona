/*
 * Copyright 2025 Daytona Platforms Inc.
 * SPDX-License-Identifier: AGPL-3.0
 */

import {
  S3Client,
  ListObjectsV2Command,
  DeleteObjectsCommand,
  DeleteObjectCommand,
  ListObjectVersionsCommand,
  DeleteBucketCommand,
} from '@aws-sdk/client-s3'

async function deleteObjectsBatch(
  s3: S3Client,
  bucket: string,
  objects: Array<{ Key?: string; VersionId?: string }>,
): Promise<void> {
  const validObjects = objects.filter((o): o is { Key: string; VersionId?: string } => Boolean(o.Key))
  if (!validObjects.length) {
    return
  }
  try {
    await s3.send(
      new DeleteObjectsCommand({
        Bucket: bucket,
        Delete: { Objects: validObjects, Quiet: true },
      }),
    )
  } catch {
    // Some S3-compatible providers (e.g. Aliyun OSS without Content-MD5) reject batch DeleteObjects;
    // fall back to per-object deletes so volume cleanup never stalls.
    for (const item of validObjects) {
      await s3.send(
        new DeleteObjectCommand({
          Bucket: bucket,
          Key: item.Key,
          VersionId: item.VersionId,
        }),
      )
    }
  }
}

export async function deleteS3Prefix(s3: S3Client, bucket: string, prefix: string): Promise<void> {
  const normalized = prefix.replace(/^\/+/, '')
  if (!normalized || !normalized.endsWith('/') || normalized === '/') {
    throw new Error(`Refusing to delete unsafe S3 prefix: "${prefix}"`)
  }

  // First delete any object versions & delete markers under prefix (if versioning is enabled)
  try {
    let keyMarker: string | undefined
    let versionIdMarker: string | undefined
    do {
      const versions = await s3.send(
        new ListObjectVersionsCommand({
          Bucket: bucket,
          Prefix: normalized,
          KeyMarker: keyMarker,
          VersionIdMarker: versionIdMarker,
        }),
      )
      const items = [
        ...(versions.Versions || []).map((v) => ({ Key: v.Key, VersionId: v.VersionId })),
        ...(versions.DeleteMarkers || []).map((d) => ({ Key: d.Key, VersionId: d.VersionId })),
      ]
      await deleteObjectsBatch(s3, bucket, items)
      keyMarker = versions.NextKeyMarker
      versionIdMarker = versions.NextVersionIdMarker
    } while (keyMarker || versionIdMarker)
  } catch (error) {
    // Aliyun OSS returns AccessDenied when the RAM user lacks oss:ListObjectVersions
    // on unversioned buckets; fall through to ListObjectsV2 + DeleteObject cleanup.
    if (error?.name !== 'NotImplemented' && error?.name !== 'NoSuchKey' && error?.name !== 'AccessDenied') {
      throw error
    }
  }

  // Then delete any remaining live objects under prefix
  let continuationToken: string | undefined
  do {
    const list = await s3.send(
      new ListObjectsV2Command({
        Bucket: bucket,
        Prefix: normalized,
        ContinuationToken: continuationToken,
      }),
    )
    if (list.Contents && list.Contents.length) {
      await deleteObjectsBatch(
        s3,
        bucket,
        list.Contents.map((o) => ({ Key: o.Key })),
      )
    }
    continuationToken = list.NextContinuationToken
  } while (continuationToken)
}

export async function deleteS3Bucket(s3: S3Client, bucket: string): Promise<void> {
  // First delete all object versions & delete markers (if any exist)
  let keyMarker: string | undefined
  let versionIdMarker: string | undefined
  do {
    const versions = await s3.send(
      new ListObjectVersionsCommand({
        Bucket: bucket,
        KeyMarker: keyMarker,
        VersionIdMarker: versionIdMarker,
      }),
    )
    const items = [
      ...(versions.Versions || []).map((v) => ({ Key: v.Key, VersionId: v.VersionId })),
      ...(versions.DeleteMarkers || []).map((d) => ({ Key: d.Key, VersionId: d.VersionId })),
    ]
    if (items.length) {
      await s3.send(
        new DeleteObjectsCommand({
          Bucket: bucket,
          Delete: { Objects: items, Quiet: true },
        }),
      )
    }
    keyMarker = versions.NextKeyMarker
    versionIdMarker = versions.NextVersionIdMarker
  } while (keyMarker || versionIdMarker)

  // Then delete any remaining live objects (for unversioned buckets)
  let continuationToken: string | undefined
  do {
    const list = await s3.send(
      new ListObjectsV2Command({
        Bucket: bucket,
        ContinuationToken: continuationToken,
      }),
    )
    if (list.Contents && list.Contents.length) {
      await s3.send(
        new DeleteObjectsCommand({
          Bucket: bucket,
          Delete: {
            Objects: list.Contents.map((o) => ({ Key: o.Key })),
            Quiet: true,
          },
        }),
      )
    }
    continuationToken = list.NextContinuationToken
  } while (continuationToken)

  // Finally delete the (now-empty) bucket
  await s3.send(new DeleteBucketCommand({ Bucket: bucket }))
}
