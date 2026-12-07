package docker

import (
	"context"
	"slices"
	"testing"
)

func strPtr(s string) *string { return &s }

func TestGetMountCmdExternalBucketRoot(t *testing.T) {
	d := &DockerClient{
		volumeSharedBucket:       "hmh-daytona-test",
		volumeSharedBucketPrefix: "volumes/",
	}
	cmd := d.getMountCmd(context.Background(), volumeMountTarget{
		volumeIdPrefixed: "daytona-volume-11111111-2222-3333-4444-555555555555",
		mountPath:        "/mnt/daytona-volume-11111111-2222-3333-4444-555555555555",
		bucketName:       "hmh-storage",
	})
	if slices.Contains(cmd.Args, "--prefix") {
		t.Fatalf("unexpected --prefix for external bucket root mount: %v", cmd.Args)
	}
	n := len(cmd.Args)
	if n < 2 || cmd.Args[n-2] != "hmh-storage" || cmd.Args[n-1] != "/mnt/daytona-volume-11111111-2222-3333-4444-555555555555" {
		t.Fatalf("unexpected args for external bucket root: %v", cmd.Args)
	}
}

func TestGetMountCmdExternalBucketWithPrefix(t *testing.T) {
	d := &DockerClient{
		volumeSharedBucket:       "hmh-daytona-test",
		volumeSharedBucketPrefix: "volumes/",
	}
	cmd := d.getMountCmd(context.Background(), volumeMountTarget{
		volumeIdPrefixed: "daytona-volume-11111111-2222-3333-4444-555555555555",
		mountPath:        "/mnt/daytona-volume-11111111-2222-3333-4444-555555555555",
		bucketName:       "hmh-bigbang-test-storage",
		bucketPrefix:     "runs/",
	})
	idx := slices.Index(cmd.Args, "--prefix")
	if idx == -1 || idx+3 >= len(cmd.Args) {
		t.Fatalf("expected --prefix <prefix> <bucket> <path>, got %v", cmd.Args)
	}
	if cmd.Args[idx+1] != "runs/" || cmd.Args[idx+2] != "hmh-bigbang-test-storage" {
		t.Fatalf("unexpected prefix/bucket args: %v", cmd.Args[idx:])
	}
}

func TestValidateExternalBucketSpec(t *testing.T) {
	b, p, err := validateExternalBucketSpec(strPtr("hmh-storage"), nil)
	if err != nil || b != "hmh-storage" || p != "" {
		t.Fatalf("unexpected result: b=%q p=%q err=%v", b, p, err)
	}
	b, p, err = validateExternalBucketSpec(strPtr("hmh-bigbang-test-storage"), strPtr("/runs/v1"))
	if err != nil || b != "hmh-bigbang-test-storage" || p != "runs/v1/" {
		t.Fatalf("unexpected result: b=%q p=%q err=%v", b, p, err)
	}
	if _, _, err := validateExternalBucketSpec(strPtr("--evil"), nil); err == nil {
		t.Fatalf("expected error for flag-like bucket name")
	}
	if _, _, err := validateExternalBucketSpec(strPtr("hmh-storage"), strPtr("../escape")); err == nil {
		t.Fatalf("expected error for traversal prefix")
	}
}

func TestGetMountCmdSharedBucket(t *testing.T) {
	d := &DockerClient{
		volumeSharedBucket:       "hmh-daytona-test",
		volumeSharedBucketPrefix: "volumes/",
	}
	cmd := d.getMountCmd(context.Background(), volumeMountTarget{
		volumeIdPrefixed: "daytona-volume-11111111-2222-3333-4444-555555555555",
		mountPath:        "/mnt/daytona-volume-11111111-2222-3333-4444-555555555555",
	})
	idx := slices.Index(cmd.Args, "--prefix")
	if idx == -1 || idx+3 >= len(cmd.Args) {
		t.Fatalf("expected --prefix <prefix> <bucket> <path> in args, got %v", cmd.Args)
	}
	if got, want := cmd.Args[idx+1], "volumes/11111111-2222-3333-4444-555555555555/"; got != want {
		t.Fatalf("prefix = %q, want %q", got, want)
	}
	if got, want := cmd.Args[idx+2], "hmh-daytona-test"; got != want {
		t.Fatalf("bucket = %q, want %q", got, want)
	}
	if got, want := cmd.Args[idx+3], "/mnt/daytona-volume-11111111-2222-3333-4444-555555555555"; got != want {
		t.Fatalf("mount path = %q, want %q", got, want)
	}
}

func TestGetMountCmdPerVolumeBucket(t *testing.T) {
	d := &DockerClient{}
	cmd := d.getMountCmd(context.Background(), volumeMountTarget{
		volumeIdPrefixed: "daytona-volume-11111111-2222-3333-4444-555555555555",
		mountPath:        "/mnt/daytona-volume-11111111-2222-3333-4444-555555555555",
	})
	if slices.Contains(cmd.Args, "--prefix") {
		t.Fatalf("unexpected --prefix in per-volume bucket mode: %v", cmd.Args)
	}
	n := len(cmd.Args)
	if n < 2 || cmd.Args[n-2] != "daytona-volume-11111111-2222-3333-4444-555555555555" {
		t.Fatalf("expected per-volume bucket name as penultimate arg, got %v", cmd.Args)
	}
}
