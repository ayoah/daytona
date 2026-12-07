/*
 * Copyright 2025 Daytona Platforms Inc.
 * SPDX-License-Identifier: AGPL-3.0
 */

export interface ExternalVolumeBucketTarget {
  bucketName: string
  bucketPrefix?: string
}

const S3_BUCKET_NAME_REGEX = /^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/

function normalizePrefix(raw: string): string {
  const cleaned = raw.trim().replace(/^\/+/, '')
  if (!cleaned) {
    return ''
  }
  const segments = cleaned.split('/').filter(Boolean)
  if (segments.some((seg) => seg === '..' || seg === '.')) {
    throw new Error(`Invalid external volume bucket prefix: "${raw}"`)
  }
  return `${segments.join('/')}/`
}

/**
 * Parses VOLUME_EXTERNAL_BUCKETS environment variable.
 *
 * Supported comma-separated entry formats:
 *   - "<volumeName>=<bucketName>"               (mount bucket root)
 *   - "<volumeName>=<bucketName>/<prefix>"      (mount bucket under <prefix>/)
 *   - "<bucketName>"                            (shorthand for "<bucketName>=<bucketName>")
 */
export function parseExternalVolumeBuckets(raw?: string): Map<string, ExternalVolumeBucketTarget> {
  const result = new Map<string, ExternalVolumeBucketTarget>()
  if (!raw || !raw.trim()) {
    return result
  }

  for (const rawEntry of raw.split(',')) {
    const entry = rawEntry.trim()
    if (!entry) {
      continue
    }

    let volumeName: string
    let targetSpec: string
    const eqIdx = entry.indexOf('=')
    if (eqIdx === -1) {
      volumeName = entry
      targetSpec = entry
    } else {
      volumeName = entry.slice(0, eqIdx).trim()
      targetSpec = entry.slice(eqIdx + 1).trim()
    }

    if (!volumeName || !targetSpec) {
      throw new Error(`Invalid VOLUME_EXTERNAL_BUCKETS entry: "${entry}"`)
    }

    const slashIdx = targetSpec.indexOf('/')
    const bucketName = (slashIdx === -1 ? targetSpec : targetSpec.slice(0, slashIdx)).trim()
    const rawPrefix = slashIdx === -1 ? '' : targetSpec.slice(slashIdx + 1)

    if (!S3_BUCKET_NAME_REGEX.test(bucketName)) {
      throw new Error(`Invalid S3/OSS bucket name "${bucketName}" in VOLUME_EXTERNAL_BUCKETS entry "${entry}"`)
    }

    const bucketPrefix = normalizePrefix(rawPrefix)
    result.set(volumeName, bucketPrefix ? { bucketName, bucketPrefix } : { bucketName })
  }

  return result
}
