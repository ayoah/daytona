// Copyright 2025 Daytona Platforms Inc.
// SPDX-License-Identifier: AGPL-3.0

package dto

type VolumeDTO struct {
	VolumeId     string  `json:"volumeId"`
	MountPath    string  `json:"mountPath"`
	Subpath      *string `json:"subpath,omitempty"`
	BucketName   *string `json:"bucketName,omitempty"`
	BucketPrefix *string `json:"bucketPrefix,omitempty"`
}
