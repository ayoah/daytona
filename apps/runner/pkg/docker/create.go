// Copyright 2025 Daytona Platforms Inc.
// SPDX-License-Identifier: AGPL-3.0

package docker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/containerd/errdefs"
	"github.com/daytonaio/common-go/pkg/timer"
	"github.com/daytonaio/runner/pkg/api/dto"
	"github.com/daytonaio/runner/pkg/common"
	"github.com/daytonaio/runner/pkg/models/enums"
	"github.com/docker/docker/api/types/image"

	common_errors "github.com/daytonaio/common-go/pkg/errors"
)

// CreateSandboxResult captures the identifiers and runtime endpoints produced by DockerClient.Create.
type CreateSandboxResult struct {
	ContainerID   string
	DaemonVersion string
	UdpEndpoint   string
	UdpHostPort   int
}

func (d *DockerClient) Create(ctx context.Context, sandboxDto dto.CreateSandboxDTO) (CreateSandboxResult, error) {
	defer timer.Timer()()

	startTime := time.Now()
	defer func() {
		obs, err := common.ContainerOperationDuration.GetMetricWithLabelValues("create")
		if err == nil {
			obs.Observe(time.Since(startTime).Seconds())
		}
	}()

	state, err := d.GetSandboxState(ctx, sandboxDto.Id)
	if err != nil && state == enums.SandboxStateError {
		return CreateSandboxResult{}, err
	}

	if state == enums.SandboxStatePullingSnapshot {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()

		timeout := time.NewTimer(d.snapshotPullTimeout)
		defer func() {
			if !timeout.Stop() {
				select {
				case <-timeout.C:
				default:
				}
			}
		}()

		for state == enums.SandboxStatePullingSnapshot {
			select {
			case <-ctx.Done():
				return CreateSandboxResult{}, ctx.Err()
			case <-timeout.C:
				return CreateSandboxResult{}, common_errors.NewRequestTimeoutError(fmt.Errorf("timed out waiting for sandbox %s snapshot pull to complete", sandboxDto.Id))
			case <-ticker.C:
				state, err = d.GetSandboxState(ctx, sandboxDto.Id)
				if err != nil && state == enums.SandboxStateError {
					return CreateSandboxResult{}, err
				}
			}
		}
	}

	if state == enums.SandboxStateStarted || state == enums.SandboxStateStarting {
		c, err := d.ContainerInspect(ctx, sandboxDto.Id)
		if err != nil {
			return CreateSandboxResult{}, err
		}

		// Re-assert link-network wiring on retries so idempotent creates still end
		// up with both sandboxes connected to the shared network.
		if _, err := d.reconcileFollowerLinkNetwork(ctx, sandboxDto); err != nil {
			return CreateSandboxResult{}, err
		}

		containerIP := GetContainerIpAddress(ctx, c)
		if containerIP == "" {
			return CreateSandboxResult{}, errors.New("sandbox IP not found? Is the sandbox started?")
		}

		udpAlloc := ExtractUdpAllocation(c)
		res := CreateSandboxResult{
			ContainerID: sandboxDto.Id,
		}
		if udpAlloc != nil {
			res.UdpEndpoint = udpAlloc.Endpoint()
			res.UdpHostPort = udpAlloc.HostPort
		}

		// Android-device sandboxes do not run the daytona daemon; their readiness is
		// signaled by the ADB port accepting TCP connections. Match Start's behavior
		// by branching on the inspected container label rather than the DTO.
		if isAndroidDeviceContainer(c) {
			if err := d.waitForAdbRunning(ctx, containerIP); err != nil {
				return CreateSandboxResult{}, err
			}
			return res, nil
		}

		daemonVersion, err := d.waitForDaemonRunning(ctx, containerIP, sandboxDto.AuthToken)
		if err != nil {
			return CreateSandboxResult{}, err
		}

		res.DaemonVersion = daemonVersion
		return res, nil
	}

	if state == enums.SandboxStateStopped || state == enums.SandboxStateCreating {
		// A follower whose first Create attempt crashed between ContainerCreate and
		// NetworkConnect lands here on retry. Reconcile the link network BEFORE Start
		if _, err := d.reconcileFollowerLinkNetwork(ctx, sandboxDto); err != nil {
			return CreateSandboxResult{}, err
		}

		metadata := maps.Clone(sandboxDto.Metadata)
		if len(sandboxDto.Volumes) > 0 {
			if metadata == nil {
				metadata = make(map[string]string)
			}
			volumesJSON, err := json.Marshal(sandboxDto.Volumes)
			if err == nil {
				metadata["volumes"] = string(volumesJSON)
			}
		}
		startedContainer, daemonVersion, err := d.Start(ctx, sandboxDto.Id, sandboxDto.AuthToken, metadata)
		if err != nil {
			return CreateSandboxResult{}, err
		}

		res := CreateSandboxResult{
			ContainerID:   sandboxDto.Id,
			DaemonVersion: daemonVersion,
		}
		if udpAlloc := ExtractUdpAllocation(startedContainer); udpAlloc != nil {
			res.UdpEndpoint = udpAlloc.Endpoint()
			res.UdpHostPort = udpAlloc.HostPort
		}
		return res, nil
	}

	// Validate linked-sandbox preconditions and prep the shared network before we
	// pull the image / create the container, so failures show up early without any
	// wasted work. At this point the follower container does not yet exist, so we
	// only run the owner-side prep — the follower-side attach happens after
	// ContainerCreate below.
	linkedOwnerId, err := d.prepareLinkedSandboxNetwork(ctx, sandboxDto)
	if err != nil {
		return CreateSandboxResult{}, err
	}

	image, err := d.PullImage(ctx, sandboxDto.Snapshot, sandboxDto.Registry, &sandboxDto.Id)
	if err != nil {
		return CreateSandboxResult{}, err
	}

	err = d.validateImageArchitecture(image)
	if err != nil {
		d.logger.ErrorContext(ctx, "Failed to validate image architecture", "error", err)
		return CreateSandboxResult{}, err
	}

	volumeMountPathBinds := make([]string, 0)
	if sandboxDto.Volumes != nil {
		volumeMountPathBinds, err = d.getVolumesMountPathBinds(ctx, sandboxDto.Volumes)
		if err != nil {
			return CreateSandboxResult{}, err
		}
	}

	// Pin GPU sandboxes to a single physical card. The allocator mutex must
	// be held across ContainerCreate so concurrent creators see the new
	// daytona.gpu_index label on their next scan and skip this index, but it
	// must NOT be held across the subsequent Start() / network setup which
	// can take seconds and would otherwise serialize every GPU sandbox
	// creation on the runner.
	var (
		gpuIndex   *int
		releaseGpu func()
	)
	if d.gpuEnabled && sandboxDto.GpuQuota > 0 {
		idx, release, err := d.gpuAllocator.Acquire(ctx, d)
		if err != nil {
			return CreateSandboxResult{}, err
		}
		releaseGpu = release
		// Safety net: if anything between here and the explicit release
		// below returns / panics, the mutex still gets released.
		defer func() {
			if releaseGpu != nil {
				releaseGpu()
			}
		}()
		gpuIndex = &idx
	}

	var (
		udpAlloc   *UdpAllocation
		releaseUdp func()
	)
	if sandboxDto.ExposeUdpPort != nil && *sandboxDto.ExposeUdpPort > 0 {
		alloc, release, err := d.udpAllocator.Acquire(ctx, d, *sandboxDto.ExposeUdpPort)
		if err != nil {
			return CreateSandboxResult{}, err
		}
		releaseUdp = release
		defer func() {
			if releaseUdp != nil {
				releaseUdp()
			}
		}()
		udpAlloc = alloc
	}

	containerConfig, hostConfig, networkingConfig, err := d.getContainerConfigs(sandboxDto, image, volumeMountPathBinds, gpuIndex, udpAlloc)
	if err != nil {
		return CreateSandboxResult{}, err
	}

	c, err := d.apiClient.ContainerCreate(ctx, containerConfig, hostConfig, networkingConfig, TargetOCIPlatform(), sandboxDto.Id)
	if err != nil {
		// Container already exists and is being created by another process
		if errdefs.IsConflict(err) {
			res := CreateSandboxResult{ContainerID: sandboxDto.Id}
			if existing, inspectErr := d.ContainerInspect(ctx, sandboxDto.Id); inspectErr == nil {
				if existingUdp := ExtractUdpAllocation(existing); existingUdp != nil {
					res.UdpEndpoint = existingUdp.Endpoint()
					res.UdpHostPort = existingUdp.HostPort
				}
			}
			return res, nil
		}
		return CreateSandboxResult{}, err
	}

	// Container with the daytona.gpu_index / daytona.udp_host_port labels now exists;
	// concurrent allocator scans will see them, so the mutexes can be released before Start().
	if releaseGpu != nil {
		releaseGpu()
		releaseGpu = nil
	}
	if releaseUdp != nil {
		releaseUdp()
		releaseUdp = nil
	}

	// Attach the follower to the owner's link network before it starts so DNS
	// resolution between the two sandboxes works from the very first boot.
	// Android-device followers are already created directly on the link network
	// (see getContainerNetworkingConfig) so that the link network becomes eth0
	// and docker-android's eth0-bound socat forwarders reach their ADB port; for
	// those we skip the post-create connect — but we still need to clear the
	// bridge port isolation Docker stamps on the freshly-created veth, since
	// connectFollowerToLinkNetwork is what does that for non-android followers.
	if linkedOwnerId != "" {
		if !sandboxDto.IsAndroidSandbox() {
			if err := d.connectFollowerToLinkNetwork(ctx, linkedOwnerId, sandboxDto.Id, sandboxDto.Name); err != nil {
				return CreateSandboxResult{}, err
			}
		} else {
			d.clearLinkNetworkIsolation(ctx, linkedOwnerId)
		}
	}

	res := CreateSandboxResult{
		ContainerID: c.ID,
	}
	if udpAlloc != nil {
		res.UdpEndpoint = udpAlloc.Endpoint()
		res.UdpHostPort = udpAlloc.HostPort
	}

	// Skip starting the container if explicitly requested
	if sandboxDto.SkipStart != nil && *sandboxDto.SkipStart {
		return res, nil
	}

	runningContainer, daemonVersion, err := d.Start(ctx, sandboxDto.Id, sandboxDto.AuthToken, sandboxDto.Metadata)
	if err != nil {
		return CreateSandboxResult{}, err
	}
	res.DaemonVersion = daemonVersion

	containerShortId := runningContainer.ID[:12]

	ip := GetContainerIpAddress(ctx, runningContainer)
	if sandboxDto.NetworkBlockAll != nil && *sandboxDto.NetworkBlockAll {
		go func() {
			err = d.netRulesManager.SetNetworkRules(containerShortId, ip, "")
			if err != nil {
				d.logger.ErrorContext(ctx, "Failed to update sandbox network settings", "error", err)
			}
		}()
	} else if sandboxDto.NetworkAllowList != nil && *sandboxDto.NetworkAllowList != "" {
		go func() {
			err = d.netRulesManager.SetNetworkRules(containerShortId, ip, *sandboxDto.NetworkAllowList)
			if err != nil {
				d.logger.ErrorContext(ctx, "Failed to update sandbox network settings", "error", err)
			}
		}()
	}

	if sandboxDto.Metadata != nil && sandboxDto.Metadata["limitNetworkEgress"] == "true" {
		go func() {
			err = d.netRulesManager.SetNetworkLimiter(containerShortId, ip)
			if err != nil {
				d.logger.ErrorContext(ctx, "Failed to update sandbox network settings", "error", err)
			}
		}()
	}

	return res, nil
}

func (p *DockerClient) validateImageArchitecture(image *image.InspectResponse) error {
	defer timer.Timer()()

	if image == nil {
		return fmt.Errorf("image not found")
	}

	if IsCompatibleImageArch(image.Architecture) {
		return nil
	}

	return common_errors.NewConflictError(incompatibleArchError(image.ID, image.Architecture))
}
