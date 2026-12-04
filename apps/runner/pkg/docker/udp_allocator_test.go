// Copyright Daytona Platforms Inc.
// SPDX-License-Identifier: AGPL-3.0

package docker

import (
	"testing"

	"github.com/docker/docker/api/types/container"
)

func TestUdpAllocatorConfigAndSelection(t *testing.T) {
	disabled := newUdpAllocator(false, "nlb.example.com", 20000, 20010)
	if disabled.Enabled() || disabled.Capacity() != 0 {
		t.Fatalf("expected disabled allocator, got enabled=%v cap=%d", disabled.Enabled(), disabled.Capacity())
	}

	invalid := newUdpAllocator(true, "nlb.example.com", 20010, 20000)
	if invalid.Enabled() || invalid.Capacity() != 0 {
		t.Fatalf("expected invalid port range to disable allocator")
	}

	alloc := newUdpAllocator(true, "nlb.example.com", 20000, 20002)
	if !alloc.Enabled() || alloc.Capacity() != 3 || alloc.PublicHost() != "nlb.example.com" {
		t.Fatalf("unexpected allocator state: enabled=%v cap=%d host=%s", alloc.Enabled(), alloc.Capacity(), alloc.PublicHost())
	}

	used := collectUsedUdpPorts([]container.Summary{
		{
			State:  "running",
			Labels: map[string]string{UdpHostPortLabel: "20000"},
		},
		{
			State: "exited",
			Labels: map[string]string{
				UdpHostPortLabel: "20001",
			},
		},
		{
			State: "removing",
			Labels: map[string]string{
				UdpHostPortLabel: "20002",
			},
		},
	})

	port, ok := pickFreeUdpPort(20000, 20002, used)
	if !ok || port != 20002 {
		t.Fatalf("expected port 20002 to be free (ignoring removing container), got port=%d ok=%v", port, ok)
	}

	used[20002] = struct{}{}
	if _, ok := pickFreeUdpPort(20000, 20002, used); ok {
		t.Fatalf("expected pool exhaustion")
	}
}

func TestExtractUdpAllocation(t *testing.T) {
	inspect := &container.InspectResponse{
		Config: &container.Config{
			Labels: map[string]string{
				UdpHostPortLabel:      "20507",
				UdpContainerPortLabel: "7777",
				UdpPublicHostLabel:    "game-nlb.example.com",
			},
		},
	}

	alloc := ExtractUdpAllocation(inspect)
	if alloc == nil {
		t.Fatalf("expected non-nil allocation")
	}
	if alloc.HostPort != 20507 || alloc.ContainerPort != 7777 || alloc.Endpoint() != "game-nlb.example.com:20507" {
		t.Fatalf("unexpected allocation: %+v", alloc)
	}
}

func TestPlatformArchNormalization(t *testing.T) {
	t.Setenv("CONTAINER_ARCH", "arm64")
	if TargetLinuxArch() != "arm64" || TargetLinuxPlatform() != "linux/arm64" {
		t.Fatalf("unexpected target platform: %s", TargetLinuxPlatform())
	}
	if !IsCompatibleImageArch("aarch64") || !IsCompatibleImageArch("arm64") {
		t.Fatalf("expected arm64/aarch64 to be compatible")
	}
	if IsCompatibleImageArch("amd64") {
		t.Fatalf("expected amd64 to be incompatible on arm64 target")
	}

	t.Setenv("CONTAINER_ARCH", "x86_64")
	if TargetLinuxArch() != "amd64" || !IsCompatibleImageArch("amd64") || !IsCompatibleImageArch("x86_64") {
		t.Fatalf("expected amd64/x86_64 to be compatible")
	}
}
