/*
 * Copyright 2025 Daytona Platforms Inc.
 * SPDX-License-Identifier: AGPL-3.0
 */

import { Injectable, Logger, OnApplicationBootstrap, OnApplicationShutdown, OnModuleInit } from '@nestjs/common'
import { InjectRepository } from '@nestjs/typeorm'
import { Repository, In } from 'typeorm'
import { Volume } from '../entities/volume.entity'
import { VolumeState } from '../enums/volume-state.enum'
import { Cron, CronExpression, SchedulerRegistry } from '@nestjs/schedule'
import {
  S3Client,
  CreateBucketCommand,
  ListBucketsCommand,
  ListObjectsV2Command,
  PutBucketTaggingCommand,
} from '@aws-sdk/client-s3'
import { InjectRedis } from '@nestjs-modules/ioredis'
import { Redis } from 'ioredis'
import { RedisLockProvider } from '../common/redis-lock.provider'
import { ExternalVolumeBucketTarget, parseExternalVolumeBuckets } from '../common/volume-bucket-mapping'
import { TypedConfigService } from '../../config/typed-config.service'
import { deleteS3Bucket, deleteS3Prefix } from '../../common/utils/delete-s3-bucket'

import { TrackableJobExecutions } from '../../common/interfaces/trackable-job-executions'
import { TrackJobExecution } from '../../common/decorators/track-job-execution.decorator'
import { setTimeout } from 'timers/promises'
import { LogExecution } from '../../common/decorators/log-execution.decorator'
import { WithInstrumentation } from '../../common/decorators/otel.decorator'

const VOLUME_STATE_LOCK_KEY = 'volume-state-'

@Injectable()
export class VolumeManager
  implements OnModuleInit, TrackableJobExecutions, OnApplicationShutdown, OnApplicationBootstrap
{
  activeJobs = new Set<string>()

  private readonly logger = new Logger(VolumeManager.name)
  private processingVolumes: Set<string> = new Set()
  private skipTestConnection = false
  private s3Client: S3Client | null = null
  private readonly sharedBucket: string | null = null
  private readonly sharedBucketPrefix: string = 'volumes/'
  private readonly externalBuckets: Map<string, ExternalVolumeBucketTarget> = new Map()

  constructor(
    @InjectRepository(Volume)
    private readonly volumeRepository: Repository<Volume>,
    private readonly configService: TypedConfigService,
    @InjectRedis() private readonly redis: Redis,
    private readonly redisLockProvider: RedisLockProvider,
    private readonly schedulerRegistry: SchedulerRegistry,
  ) {
    if (!this.configService.get('s3.endpoint')) {
      return
    }

    const endpoint = this.configService.getOrThrow('s3.endpoint')
    const region = this.configService.getOrThrow('s3.region')
    const accessKeyId = this.configService.getOrThrow('s3.accessKey')
    const secretAccessKey = this.configService.getOrThrow('s3.secretKey')
    this.skipTestConnection = this.configService.get('skipConnections')

    const explicitSharedBucket = (process.env.VOLUME_SHARED_BUCKET || '').trim()
    const useDefaultBucket = process.env.VOLUME_USE_DEFAULT_BUCKET === 'true'
    if (explicitSharedBucket) {
      this.sharedBucket = explicitSharedBucket
    } else if (useDefaultBucket) {
      const defaultBucket = (this.configService.get('s3.defaultBucket') || '').trim()
      if (!defaultBucket) {
        throw new Error('VOLUME_USE_DEFAULT_BUCKET=true requires S3_DEFAULT_BUCKET to be set')
      }
      this.sharedBucket = defaultBucket
    }

    const rawPrefix = (process.env.VOLUME_SHARED_BUCKET_PREFIX ?? 'volumes/').trim().replace(/^\/+/, '')
    this.sharedBucketPrefix = rawPrefix ? (rawPrefix.endsWith('/') ? rawPrefix : `${rawPrefix}/`) : ''
    this.externalBuckets = parseExternalVolumeBuckets(process.env.VOLUME_EXTERNAL_BUCKETS)

    // Default to virtual-hosted-style (forcePathStyle: false) for Aliyun OSS compatibility.
    // Set S3_FORCE_PATH_STYLE=true when targeting MinIO or path-style S3 endpoints.
    const forcePathStyle = process.env.S3_FORCE_PATH_STYLE === 'true'

    this.s3Client = new S3Client({
      endpoint: endpoint.startsWith('http') ? endpoint : `http://${endpoint}`,
      region,
      credentials: {
        accessKeyId,
        secretAccessKey,
      },
      forcePathStyle,
    })

    if (this.sharedBucket) {
      this.logger.log(
        `Shared volume bucket mode enabled: bucket=${this.sharedBucket}, prefix=${this.sharedBucketPrefix}`,
      )
    }
    if (this.externalBuckets.size > 0) {
      const mappings = Array.from(this.externalBuckets.entries())
        .map(([name, t]) => `${name}->${t.bucketName}${t.bucketPrefix ? '/' + t.bucketPrefix : ''}`)
        .join(', ')
      this.logger.log(`External volume bucket mappings enabled: ${mappings}`)
    }
  }

  private getSharedVolumePrefix(volumeId: string): string {
    return `${this.sharedBucketPrefix}${volumeId}/`
  }

  async onModuleInit() {
    if (!this.s3Client) {
      return
    }

    if (this.skipTestConnection) {
      this.logger.debug('Skipping S3 connection test')
      return
    }

    await this.testConnection()
  }

  onApplicationBootstrap() {
    if (!this.s3Client) {
      return
    }

    this.schedulerRegistry.getCronJob('process-pending-volumes').start()
  }

  async onApplicationShutdown() {
    //  wait for all active jobs to finish
    while (this.activeJobs.size > 0) {
      this.logger.log(`Waiting for ${this.activeJobs.size} active jobs to finish`)
      await setTimeout(1000)
    }
  }

  private async verifyBucketAccessible(bucket: string): Promise<void> {
    // Use ListObjectsV2(MaxKeys=1) instead of HeadBucket because Aliyun OSS requires
    // oss:GetBucketInfo for HeadBucket while mount-s3 only needs oss:ListObjects.
    await this.s3Client.send(new ListObjectsV2Command({ Bucket: bucket, MaxKeys: 1 }))
  }

  private async testConnection() {
    try {
      if (this.sharedBucket) {
        await this.verifyBucketAccessible(this.sharedBucket)
        this.logger.debug(`Successfully verified shared volume S3 bucket: ${this.sharedBucket}`)
        return
      }
      // Try a simple operation to test the connection
      const command = new ListBucketsCommand({})
      await this.s3Client.send(command)
      this.logger.debug('Successfully connected to S3')
    } catch (error) {
      this.logger.error('Failed to connect to S3:', error)
      throw error
    }
  }

  @Cron(CronExpression.EVERY_5_SECONDS, { name: 'process-pending-volumes', waitForCompletion: true, disabled: true })
  @TrackJobExecution()
  @LogExecution('process-pending-volumes')
  @WithInstrumentation()
  async processPendingVolumes() {
    if (!this.s3Client) {
      return
    }

    try {
      // Lock the entire process
      const lockKey = 'process-pending-volumes'
      if (!(await this.redisLockProvider.lock(lockKey, 30))) {
        return
      }

      const pendingVolumes = await this.volumeRepository.find({
        where: {
          state: In([VolumeState.PENDING_CREATE, VolumeState.PENDING_DELETE]),
        },
      })

      await Promise.all(
        pendingVolumes.map(async (volume) => {
          if (this.processingVolumes.has(volume.id)) {
            return
          }

          // Get lock for this specific volume
          const volumeLockKey = `${VOLUME_STATE_LOCK_KEY}${volume.id}`
          const acquired = await this.redisLockProvider.lock(volumeLockKey, 30)
          if (!acquired) {
            return
          }

          try {
            this.processingVolumes.add(volume.id)
            await this.processVolumeState(volume)
          } finally {
            this.processingVolumes.delete(volume.id)
            await this.redisLockProvider.unlock(volumeLockKey)
          }
        }),
      )

      await this.redisLockProvider.unlock(lockKey)
    } catch (error) {
      this.logger.error('Error processing pending volumes:', error)
    }
  }

  private async processVolumeState(volume: Volume): Promise<void> {
    const volumeLockKey = `${VOLUME_STATE_LOCK_KEY}${volume.id}`

    try {
      switch (volume.state) {
        case VolumeState.PENDING_CREATE:
          await this.handlePendingCreate(volume, volumeLockKey)
          break
        case VolumeState.PENDING_DELETE:
          await this.handlePendingDelete(volume, volumeLockKey)
          break
      }
    } catch (error) {
      this.logger.error(`Error processing volume ${volume.id}:`, error)
      await this.volumeRepository.update(volume.id, {
        state: VolumeState.ERROR,
        errorReason: error.message,
      })
    }
  }

  private async handlePendingCreate(volume: Volume, lockKey: string): Promise<void> {
    try {
      // Refresh lock before state change
      await this.redis.setex(lockKey, 30, '1')

      // Update state to CREATING
      await this.volumeRepository.save({
        ...volume,
        state: VolumeState.CREATING,
      })

      // Refresh lock before S3 operation
      await this.redis.setex(lockKey, 30, '1')

      const externalTarget = this.externalBuckets.get(volume.name)
      if (externalTarget) {
        // External pre-created bucket mode: verify bucket is readable; never create a new bucket.
        await this.verifyBucketAccessible(externalTarget.bucketName)
      } else if (this.sharedBucket) {
        // Shared-bucket mode: never create per-volume buckets; verify the pre-created bucket is readable.
        await this.verifyBucketAccessible(this.sharedBucket)
      } else {
        // Create bucket in Minio/S3
        const createBucketCommand = new CreateBucketCommand({
          Bucket: volume.getBucketName(),
        })

        await this.s3Client.send(createBucketCommand)

        // Aliyun OSS rejects S3 PutBucketTagging with OperationNotSupported; skip unless explicitly enabled.
        if (process.env.S3_ENABLE_BUCKET_TAGGING === 'true') {
          await this.s3Client.send(
            new PutBucketTaggingCommand({
              Bucket: volume.getBucketName(),
              Tagging: {
                TagSet: [
                  {
                    Key: 'VolumeId',
                    Value: volume.id,
                  },
                  {
                    Key: 'OrganizationId',
                    Value: volume.organizationId,
                  },
                  {
                    Key: 'Environment',
                    Value: this.configService.get('environment'),
                  },
                ],
              },
            }),
          )
        }
      }

      // Refresh lock before final state update
      await this.redis.setex(lockKey, 30, '1')

      // Update volume state to READY
      await this.volumeRepository.save({
        ...volume,
        state: VolumeState.READY,
      })
      this.logger.debug(`Volume ${volume.id} created successfully`)
    } catch (error) {
      this.logger.error(`Error creating volume ${volume.id}:`, error)
      await this.volumeRepository.save({
        ...volume,
        state: VolumeState.ERROR,
        errorReason: error.message,
      })
    }
  }

  private async handlePendingDelete(volume: Volume, lockKey: string): Promise<void> {
    try {
      // Refresh lock before state change
      await this.redis.setex(lockKey, 30, '1')

      // Update state to DELETING
      await this.volumeRepository.save({
        ...volume,
        state: VolumeState.DELETING,
      })

      // Refresh lock before S3 operation
      await this.redis.setex(lockKey, 30, '1')

      const externalTarget = this.externalBuckets.get(volume.name)
      if (externalTarget) {
        // External pre-created bucket mode: never delete the bucket or its objects (owned by external services).
        this.logger.log(
          `Skipping S3 deletion for external volume ${volume.id} (name=${volume.name}, bucket=${externalTarget.bucketName})`,
        )
      } else if (this.sharedBucket) {
        // Shared-bucket mode: delete only this volume's prefix, never the shared bucket itself.
        await deleteS3Prefix(this.s3Client, this.sharedBucket, this.getSharedVolumePrefix(volume.id))
      } else {
        // Delete bucket from Minio/S3
        try {
          await deleteS3Bucket(this.s3Client, volume.getBucketName())
        } catch (error) {
          if (error.name === 'NoSuchBucket') {
            this.logger.warn(`Bucket for volume ${volume.id} does not exist, treating as already deleted`)
          } else if (error.name === 'BucketNotEmpty') {
            throw new Error('Volume deletion failed because the bucket is not empty. You may retry deletion.')
          } else {
            throw error
          }
        }
      }

      // Refresh lock before final state update
      await this.redis.setex(lockKey, 30, '1')

      // Delete any existing volume record with the deleted state and the same name in the same organization
      await this.volumeRepository.delete({
        organizationId: volume.organizationId,
        name: `${volume.name}-deleted`,
        state: VolumeState.DELETED,
      })

      // Update volume state to DELETED and rename
      await this.volumeRepository.save({
        ...volume,
        state: VolumeState.DELETED,
        name: `${volume.name}-deleted`,
      })
      this.logger.debug(`Volume ${volume.id} deleted successfully`)
    } catch (error) {
      this.logger.error(`Error deleting volume ${volume.id}:`, error)
      await this.volumeRepository.save({
        ...volume,
        state: VolumeState.ERROR,
        errorReason: error.message,
      })
    }
  }
}
