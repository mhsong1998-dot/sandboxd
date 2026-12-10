// Copyright (c) 2026 Ant Group Corporation.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package runsc

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/inclusionAI/sandboxd/pkg/errord"
	runtimecore "github.com/inclusionAI/sandboxd/pkg/runtime"
	"golang.org/x/sys/unix"
)

const (
	contMgrMount   = "containerManager.Mount"
	contMgrUnmount = "containerManager.Unmount"
	contMgrMounts  = "containerManager.Mounts"
)

var _ runtimecore.DynamicMountHandler = (*Handler)(nil)
var _ runtimecore.DynamicMountHandler = (*Client)(nil)

type dynamicMountArgs struct {
	payload filePayload

	ContainerID string
	Source      string
	Destination string
	FsType      string
}

func (a *dynamicMountArgs) filePayload() []*os.File         { return a.payload.Files }
func (a *dynamicMountArgs) setFilePayload(files []*os.File) { a.payload.Files = files }

type dynamicUnmountArgs struct {
	ContainerID string
	Destination string
}

func (r *Handler) dynamicMountClient() (runtimecore.DynamicMountHandler, error) {
	client, ok := r.runsc.(runtimecore.DynamicMountHandler)
	if !ok {
		return nil, fmt.Errorf("%w: runsc client has no dynamic mount capability", errord.ErrNotImplemented)
	}
	return client, nil
}

func (r *Handler) Mount(ctx context.Context, id string, mount runtimecore.Mount) error {
	client, err := r.dynamicMountClient()
	if err != nil {
		return err
	}
	return client.Mount(ctx, id, mount)
}

func (r *Handler) Unmount(ctx context.Context, id, destination string) error {
	client, err := r.dynamicMountClient()
	if err != nil {
		return err
	}
	return client.Unmount(ctx, id, destination)
}

func (r *Handler) Mounts(ctx context.Context, id string) ([]runtimecore.Mount, error) {
	client, err := r.dynamicMountClient()
	if err != nil {
		return nil, err
	}
	return client.Mounts(ctx, id)
}

// Mount donates one read-only EROFS image FD to the live sentry. The same
// connection first queries Mounts: older sentries expose Mount without the
// checkpoint-safe dynamic mount contract and must never receive this mutation.
func (c *Client) Mount(ctx context.Context, id string, mount runtimecore.Mount) error {
	if mount.Type != "erofs" {
		return fmt.Errorf("%w: dynamic mounts require type erofs", errord.ErrInvalidArgument)
	}
	if !filepath.IsAbs(mount.Source) || filepath.Clean(mount.Source) != mount.Source || strings.ContainsRune(mount.Source, '\x00') {
		return fmt.Errorf("%w: mount source must be a canonical absolute host path", errord.ErrInvalidArgument)
	}
	if err := validateDynamicMountDestination(mount.Destination); err != nil {
		return err
	}
	if len(mount.Options) > 1 || (len(mount.Options) == 1 && mount.Options[0] != "ro") {
		return fmt.Errorf("%w: dynamic EROFS mount options must be empty or ro", errord.ErrInvalidArgument)
	}
	conn, err := c.connectDynamicMount(ctx, id)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := queryDynamicMounts(ctx, conn, id); err != nil {
		return err
	}
	image, err := openDynamicMountSource(mount.Source)
	if err != nil {
		return err
	}
	defer image.Close()
	args := &dynamicMountArgs{
		payload:     filePayload{Files: []*os.File{image}},
		ContainerID: id, Source: mount.Source, Destination: mount.Destination, FsType: mount.Type,
	}
	return callDynamicMount(ctx, conn, contMgrMount, args, nil)
}

func (c *Client) Unmount(ctx context.Context, id, destination string) error {
	if err := validateDynamicMountDestination(destination); err != nil {
		return err
	}
	conn, err := c.connectDynamicMount(ctx, id)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := queryDynamicMounts(ctx, conn, id); err != nil {
		return err
	}
	return callDynamicMount(ctx, conn, contMgrUnmount, &dynamicUnmountArgs{ContainerID: id, Destination: destination}, nil)
}

// Mounts returns the sentry's current managed OCI configuration. It does not
// infer support from the installed runsc binary: existing sentries may be older.
func (c *Client) Mounts(ctx context.Context, id string) ([]runtimecore.Mount, error) {
	conn, err := c.connectDynamicMount(ctx, id)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return queryDynamicMounts(ctx, conn, id)
}

func (c *Client) connectDynamicMount(ctx context.Context, id string) (*rpcClient, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, fmt.Errorf("%w: container id is empty", errord.ErrInvalidArgument)
	}
	state, err := c.loadState(id)
	if err != nil {
		return nil, fmt.Errorf("load runsc state for %s: %w", id, err)
	}
	conn, err := connectRPC(state.Sandbox.ControlSocketPath)
	if err != nil {
		return nil, fmt.Errorf("connect runsc control socket for %s: %w", id, err)
	}
	return conn, nil
}

func queryDynamicMounts(ctx context.Context, conn controlRPC, id string) ([]runtimecore.Mount, error) {
	var mounts []runtimecore.Mount
	if err := callDynamicMount(ctx, conn, contMgrMounts, &id, &mounts); err != nil {
		return nil, err
	}
	return mounts, nil
}

func callDynamicMount(ctx context.Context, conn controlRPC, method string, args, result any) error {
	err := callContext(ctx, conn, method, args, result)
	if err == nil {
		return nil
	}
	var remote remoteError
	if errors.As(err, &remote) {
		// A remote error is an explicit rejection. Transport errors and context
		// cancellation below remain unclassified: the mutation may have run.
		class := errord.ErrFailedPrecondition
		switch message := remote.Message; {
		case message == "unknown method":
			class = errord.ErrNotImplemented
		case message == unix.EINVAL.Error(),
			strings.HasPrefix(message, "source must be an absolute, clean path:"),
			strings.HasPrefix(message, "destination must be an absolute, clean path:"),
			strings.HasPrefix(message, "unsupported filesystem type:"),
			message == "mounting over the container root is not supported",
			message == "unmounting the container root is not supported",
			message == "exactly one image file must be provided":
			class = errord.ErrInvalidArgument
		case message == unix.ENOENT.Error(),
			strings.HasPrefix(message, "container spec not found for "),
			strings.HasPrefix(message, "container ") && strings.HasSuffix(message, " is deleted"):
			class = errord.ErrNotFound
		}
		return fmt.Errorf("%w: runsc %s: %w", class, method, err)
	}
	return fmt.Errorf("runsc %s: %w", method, err)
}

func validateDynamicMountDestination(destination string) error {
	if destination == "/" || !path.IsAbs(destination) || path.Clean(destination) != destination || strings.ContainsRune(destination, '\x00') {
		return fmt.Errorf("%w: mount destination must be a canonical absolute non-root guest path", errord.ErrInvalidArgument)
	}
	return nil
}

func openDynamicMountSource(source string) (*os.File, error) {
	// O_NONBLOCK prevents an invalid FIFO source from blocking before fstat.
	// O_NOFOLLOW rejects a replaced final symlink; the FD pins the opened file.
	image, err := os.OpenFile(source, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, fmt.Errorf("%w: mount source cannot be a symlink: %w", errord.ErrInvalidArgument, err)
		}
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: open mount source: %w", errord.ErrNotFound, err)
		}
		if errors.Is(err, os.ErrPermission) {
			return nil, fmt.Errorf("%w: open mount source: %w", errord.ErrPermissionDenied, err)
		}
		return nil, fmt.Errorf("open mount source: %w", err)
	}
	info, err := image.Stat()
	if err != nil {
		image.Close()
		return nil, fmt.Errorf("stat mount source: %w", err)
	}
	if !info.Mode().IsRegular() {
		image.Close()
		return nil, fmt.Errorf("%w: mount source must be a regular EROFS image file", errord.ErrInvalidArgument)
	}
	return image, nil
}
