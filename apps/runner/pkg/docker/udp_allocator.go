// Copyright Daytona Platforms Inc.
// SPDX-License-Identifier: AGPL-3.0

package docker

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/docker/docker/api/types/container"
)

const (
	// UdpHostPortLabel stores the allocated host UDP port on the sandbox container.
	UdpHostPortLabel = "daytona.udp_host_port"
	// UdpContainerPortLabel stores the container-side UDP port exposed by the sandbox.
	UdpContainerPortLabel = "daytona.udp_container_port"
	// UdpPublicHostLabel stores the public host/NLB address paired with the host UDP port.
	UdpPublicHostLabel = "daytona.udp_public_host"
)

// UdpAllocation describes a host-to-container UDP port mapping assigned to a sandbox.
type UdpAllocation struct {
	ContainerPort int
	HostPort      int
	PublicHost    string
}

// Endpoint returns the "<publicHost>:<hostPort>" address reachable by external UDP clients.
func (u *UdpAllocation) Endpoint() string {
	if u == nil || u.PublicHost == "" || u.HostPort <= 0 {
		return ""
	}
	return fmt.Sprintf("%s:%d", u.PublicHost, u.HostPort)
}

// udpAllocator hands out host UDP ports from a runner-local static range
// [portStart, portEnd] for sandboxes that request UDP exposure (e.g. NLB port-range forwarding).
type udpAllocator struct {
	mu         sync.Mutex
	enabled    bool
	publicHost string
	portStart  int
	portEnd    int
}

func newUdpAllocator(enabled bool, publicHost string, portStart, portEnd int) *udpAllocator {
	if !enabled || strings.TrimSpace(publicHost) == "" || portStart < 1024 || portEnd < portStart || portEnd > 65535 {
		return &udpAllocator{enabled: false}
	}
	return &udpAllocator{
		enabled:    true,
		publicHost: strings.TrimSpace(publicHost),
		portStart:  portStart,
		portEnd:    portEnd,
	}
}

func (a *udpAllocator) Enabled() bool {
	return a != nil && a.enabled
}

func (a *udpAllocator) Capacity() int {
	if !a.Enabled() {
		return 0
	}
	return a.portEnd - a.portStart + 1
}

func (a *udpAllocator) PublicHost() string {
	if !a.Enabled() {
		return ""
	}
	return a.publicHost
}

// Acquire locks the allocator, scans all non-removing containers on the runner for
// daytona.udp_host_port labels (and host port bindings), and returns the lowest free
// UDP port in [portStart, portEnd]. The caller MUST defer release() and MUST call
// ContainerCreate (setting UdpHostPortLabel) BEFORE release() runs.
func (a *udpAllocator) Acquire(ctx context.Context, d *DockerClient, containerPort int) (*UdpAllocation, func(), error) {
	if !a.Enabled() {
		return nil, nil, fmt.Errorf("UDP port pool is not enabled on this runner")
	}
	if containerPort < 1 || containerPort > 65535 {
		return nil, nil, fmt.Errorf("invalid UDP container port: %d", containerPort)
	}

	a.mu.Lock()
	release := func() { a.mu.Unlock() }

	containers, err := d.apiClient.ContainerList(ctx, container.ListOptions{All: true})
	if err != nil {
		release()
		return nil, nil, fmt.Errorf("list containers for UDP port allocation: %w", err)
	}

	used := collectUsedUdpPorts(containers)
	hostPort, ok := pickFreeUdpPort(a.portStart, a.portEnd, used)
	if !ok {
		release()
		return nil, nil, fmt.Errorf("no free UDP port available on runner (range %d-%d)", a.portStart, a.portEnd)
	}

	return &UdpAllocation{
		ContainerPort: containerPort,
		HostPort:      hostPort,
		PublicHost:    a.publicHost,
	}, release, nil
}

func collectUsedUdpPorts(containers []container.Summary) map[int]struct{} {
	used := make(map[int]struct{}, len(containers))
	for _, c := range containers {
		// Containers in "removing" state are being deleted; any other existing container
		// (including stopped/created) retains its HostConfig.PortBindings until removed.
		if c.State == "removing" {
			continue
		}
		if v, ok := c.Labels[UdpHostPortLabel]; ok {
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				used[n] = struct{}{}
			}
		}
		for _, p := range c.Ports {
			if strings.EqualFold(p.Type, "udp") && p.PublicPort > 0 {
				used[int(p.PublicPort)] = struct{}{}
			}
		}
	}
	return used
}

func pickFreeUdpPort(start, end int, used map[int]struct{}) (int, bool) {
	for port := start; port <= end; port++ {
		if _, taken := used[port]; !taken {
			return port, true
		}
	}
	return 0, false
}

// ExtractUdpAllocation reads the UDP port mapping metadata recorded on an existing container.
func ExtractUdpAllocation(c *container.InspectResponse) *UdpAllocation {
	if c == nil || c.Config == nil || c.Config.Labels == nil {
		return nil
	}
	hostPortStr := c.Config.Labels[UdpHostPortLabel]
	if hostPortStr == "" {
		return nil
	}
	hostPort, err := strconv.Atoi(hostPortStr)
	if err != nil || hostPort <= 0 {
		return nil
	}
	containerPort, _ := strconv.Atoi(c.Config.Labels[UdpContainerPortLabel])
	return &UdpAllocation{
		ContainerPort: containerPort,
		HostPort:      hostPort,
		PublicHost:    c.Config.Labels[UdpPublicHostLabel],
	}
}
