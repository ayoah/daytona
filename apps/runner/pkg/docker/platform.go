// Copyright Daytona Platforms Inc.
// SPDX-License-Identifier: AGPL-3.0

package docker

import (
	"fmt"
	"os"
	"runtime"
	"strings"

	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

// TargetLinuxArch returns the Linux container CPU architecture used by this runner.
// Defaults to the host Go architecture (amd64 or arm64), and can be overridden via
// the CONTAINER_ARCH environment variable (e.g. "arm64" or "amd64").
func TargetLinuxArch() string {
	if raw := strings.TrimSpace(strings.ToLower(os.Getenv("CONTAINER_ARCH"))); raw != "" {
		return normalizeArch(raw)
	}
	return normalizeArch(runtime.GOARCH)
}

// TargetLinuxPlatform returns the Docker platform string (e.g. "linux/amd64" or "linux/arm64").
func TargetLinuxPlatform() string {
	return "linux/" + TargetLinuxArch()
}

// TargetOCIPlatform returns the OCI v1.Platform struct for ContainerCreate.
func TargetOCIPlatform() *v1.Platform {
	return &v1.Platform{
		OS:           "linux",
		Architecture: TargetLinuxArch(),
	}
}

// IsCompatibleImageArch reports whether the inspected image architecture is compatible
// with the runner's target architecture.
func IsCompatibleImageArch(imageArch string) bool {
	target := TargetLinuxArch()
	actual := normalizeArch(imageArch)
	return actual != "" && actual == target
}

func normalizeArch(raw string) string {
	switch strings.TrimSpace(strings.ToLower(raw)) {
	case "amd64", "x86_64", "x64":
		return "amd64"
	case "arm64", "aarch64":
		return "arm64"
	default:
		return strings.TrimSpace(strings.ToLower(raw))
	}
}

func incompatibleArchError(imageID, imageArch string) error {
	return fmt.Errorf("image %s architecture (%s) is not compatible with runner target architecture (%s)", imageID, imageArch, TargetLinuxArch())
}
