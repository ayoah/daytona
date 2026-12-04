/*
 * Copyright Daytona Platforms Inc.
 * SPDX-License-Identifier: AGPL-3.0
 */
import { MigrationInterface, QueryRunner } from 'typeorm'

export class Migration1781684392117 implements MigrationInterface {
  name = 'Migration1781684392117'

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`ALTER TABLE "sandbox" ADD "expose_udp_port" integer`)
    await queryRunner.query(`ALTER TABLE "sandbox" ADD "udp_endpoint" character varying`)
    await queryRunner.query(`ALTER TABLE "sandbox" ADD "udp_host_port" integer`)
    await queryRunner.query(`ALTER TABLE "runner" ADD "udp_port_capacity" integer`)
    await queryRunner.query(`ALTER TABLE "runner" ADD "udp_public_host" character varying`)
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`ALTER TABLE "runner" DROP COLUMN "udp_public_host"`)
    await queryRunner.query(`ALTER TABLE "runner" DROP COLUMN "udp_port_capacity"`)
    await queryRunner.query(`ALTER TABLE "sandbox" DROP COLUMN "udp_host_port"`)
    await queryRunner.query(`ALTER TABLE "sandbox" DROP COLUMN "udp_endpoint"`)
    await queryRunner.query(`ALTER TABLE "sandbox" DROP COLUMN "expose_udp_port"`)
  }
}
