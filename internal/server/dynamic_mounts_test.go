// Copyright (c) 2026 Ant Group Corporation.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	runtime "github.com/inclusionAI/sandboxd/api/runtime/v1"
	"github.com/inclusionAI/sandboxd/config"
	"github.com/inclusionAI/sandboxd/pkg/errord"
	svc "github.com/inclusionAI/sandboxd/pkg/runtime"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mountTestHandler struct {
	*checkpointTestHandler
	mountMu             sync.Mutex
	current             []svc.Mount
	mountCalls          int
	busy                bool
	unknown             bool
	queryFailsAfterBusy bool
	queryErrorOnce      bool
}

func (h *mountTestHandler) Mounts(context.Context, string) ([]svc.Mount, error) {
	h.mountMu.Lock()
	defer h.mountMu.Unlock()
	if h.queryErrorOnce {
		h.queryErrorOnce = false
		return nil, errors.New("temporary query failure")
	}
	return append([]svc.Mount(nil), h.current...), nil
}

func (h *mountTestHandler) Mount(_ context.Context, _ string, m svc.Mount) error {
	h.mountMu.Lock()
	defer h.mountMu.Unlock()
	h.mountCalls++
	if h.unknown {
		return context.DeadlineExceeded
	}
	h.current = append(h.current, m)
	return nil
}

func (h *mountTestHandler) Unmount(_ context.Context, _, target string) error {
	h.mountMu.Lock()
	defer h.mountMu.Unlock()
	if h.busy {
		h.queryErrorOnce = h.queryFailsAfterBusy
		return fmt.Errorf("busy: %w", errord.ErrFailedPrecondition)
	}
	for i, m := range h.current {
		if m.Destination == target {
			h.current = append(h.current[:i], h.current[i+1:]...)
			return nil
		}
	}
	return nil
}

func newDynamicMountTest(t *testing.T) (*sandboxService, *mountTestHandler, string) {
	t.Helper()
	h := &mountTestHandler{checkpointTestHandler: newCheckpointTestHandler()}
	s := newTestService(t, map[string]svc.Handler{"runsc": h})
	t.Cleanup(s.sandboxManager.Stop)
	id := "sbox-mount-test"
	storeRunningSandbox(t, s, id, "runsc")
	return s, h, id
}

func dynamicMountRequest(id, source, target string) *runtime.MountRequest {
	return &runtime.MountRequest{SandboxID: id, Mount: &runtime.Mount{
		Type: "erofs", Target: target, Options: []string{"ro"},
		Source: &runtime.Mount_HostPath{HostPath: source},
	}}
}

func TestDynamicMountLifecycleAndRetry(t *testing.T) {
	s, h, id := newDynamicMountTest(t)
	ctx := context.Background()
	r := dynamicMountRequest(id, "/images/b2.erofs", "/tools/b2")
	_, err := s.Mount(ctx, r)
	require.NoError(t, err)
	_, err = s.Mount(ctx, r)
	require.NoError(t, err)
	require.Equal(t, 1, h.mountCalls)
	_, err = s.Mount(ctx, dynamicMountRequest(id, "/images/other.erofs", "/tools/b2"))
	require.Equal(t, codes.AlreadyExists, status.Code(err))
	sb, err := s.sandboxManager.Get(id)
	require.NoError(t, err)
	require.Equal(t, []specs.Mount{{Type: "erofs", Source: "/images/b2.erofs", Destination: "/tools/b2", Options: []string{"ro"}}}, sb.Spec.Mounts)
	h.busy = true
	_, err = s.Unmount(ctx, &runtime.UnmountRequest{SandboxID: id, Target: "/tools/b2"})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, err = os.Stat(filepath.Join(sb.PATH, mountIntentFile))
	require.True(t, errors.Is(err, os.ErrNotExist), err)
	h.busy = false
	_, err = s.Unmount(ctx, &runtime.UnmountRequest{SandboxID: id, Target: "/tools/b2"})
	require.NoError(t, err)
	_, err = s.Unmount(ctx, &runtime.UnmountRequest{SandboxID: id, Target: "/tools/b2"})
	require.NoError(t, err)
	sb, err = s.sandboxManager.Get(id)
	require.NoError(t, err)
	require.Empty(t, sb.Spec.Mounts)
}

func TestUnknownMountCannotBeDeclaredUnapplied(t *testing.T) {
	s, h, id := newDynamicMountTest(t)
	ctx := context.Background()
	h.unknown = true
	r := dynamicMountRequest(id, "/images/b2.erofs", "/tools/b2")
	_, err := s.Mount(ctx, r)
	require.Error(t, err)
	// The timed-out RPC may still execute later. Seeing the old mount state
	// cannot authorize a retry, clearing the intent, or a checkpoint.
	_, err = s.Mount(ctx, r)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Equal(t, 1, h.mountCalls)
	_, err = s.Checkpoint(ctx, &runtime.CheckpointRequest{ID: id, CheckpointDir: filepath.Join(t.TempDir(), "checkpoint"), TimeoutSeconds: 10})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Empty(t, h.checkpoints)
	// Completion observed from the live runtime is enough to commit the
	// configuration without submitting another mutation.
	h.mountMu.Lock()
	h.current = []svc.Mount{{Type: "erofs", Source: "/images/b2.erofs", Destination: "/tools/b2", Options: []string{"ro"}}}
	h.mountMu.Unlock()
	response, err := s.GetMounts(ctx, &runtime.GetMountsRequest{SandboxID: id})
	require.NoError(t, err)
	require.Len(t, response.Mounts, 1)
	require.Equal(t, 1, h.mountCalls)
	_, err = s.Checkpoint(ctx, &runtime.CheckpointRequest{ID: id, CheckpointDir: filepath.Join(t.TempDir(), "checkpoint"), TimeoutSeconds: 10})
	require.NoError(t, err)
}

func TestMountSpecWriteFailureRecoversFromIntent(t *testing.T) {
	s, _, id := newDynamicMountTest(t)
	sb, err := s.sandboxManager.Get(id)
	require.NoError(t, err)
	path := filepath.Join(sb.PATH, config.SandboxSpecFile)
	require.NoError(t, os.RemoveAll(path))
	require.NoError(t, os.Mkdir(path, 0700))
	_, err = s.Mount(context.Background(), dynamicMountRequest(id, "/images/b2.erofs", "/tools/b2"))
	require.Error(t, err)
	_, err = os.Stat(filepath.Join(sb.PATH, mountIntentFile))
	require.NoError(t, err)
	require.NoError(t, os.Remove(path))
	_, err = s.GetMounts(context.Background(), &runtime.GetMountsRequest{SandboxID: id})
	require.NoError(t, err)
	sb, err = s.sandboxManager.Get(id)
	require.NoError(t, err)
	require.Len(t, sb.Spec.Mounts, 1)
}

func TestDynamicMountRejectsUnsupportedBackendAndOptions(t *testing.T) {
	s := newTestService(t, map[string]svc.Handler{"runsc": svc.NewFakeRuntimeHandler()})
	t.Cleanup(s.sandboxManager.Stop)
	storeRunningSandbox(t, s, "sbox-test", "runsc")
	_, err := s.Mount(context.Background(), dynamicMountRequest("sbox-test", "/images/b2.erofs", "/tools/b2"))
	require.Equal(t, codes.Unimplemented, status.Code(err))
	r := dynamicMountRequest("sbox-test", "/images/b2.erofs", "/tools/b2")
	r.Mount.Options = []string{"rw"}
	_, err = s.Mount(context.Background(), r)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestDynamicMountRejectionSurvivesQueryFailure(t *testing.T) {
	s, h, id := newDynamicMountTest(t)
	ctx := context.Background()
	_, err := s.Mount(ctx, dynamicMountRequest(id, "/images/b1.erofs", "/tools/b1"))
	require.NoError(t, err)
	h.busy = true
	h.queryFailsAfterBusy = true
	_, err = s.Unmount(ctx, &runtime.UnmountRequest{SandboxID: id, Target: "/tools/b1"})
	require.Error(t, err)
	sb, err := s.sandboxManager.Get(id)
	require.NoError(t, err)
	intent, err := readMountIntent(sb.PATH)
	require.NoError(t, err)
	require.NotNil(t, intent)
	require.True(t, intent.Rejected)
	// No in-memory confirmation state survives in this replacement service.
	restarted := &sandboxService{sandboxManager: s.sandboxManager, serviceHandler: s.serviceHandler}
	_, err = restarted.GetMounts(ctx, &runtime.GetMountsRequest{SandboxID: id})
	require.NoError(t, err)
	intent, err = readMountIntent(sb.PATH)
	require.NoError(t, err)
	require.Nil(t, intent)
}

func TestDynamicMountCheckpointReservesOutputWhileStartIsUnpublished(t *testing.T) {
	s, _, id := newDynamicMountTest(t)
	starting := "sbox-starting"
	release, err := s.mutationLocks.Acquire(context.Background(), starting)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	directory := filepath.Join(t.TempDir(), "checkpoint")
	go func() {
		_, err := s.Checkpoint(ctx, &runtime.CheckpointRequest{ID: starting, CheckpointDir: directory, TimeoutSeconds: 10})
		done <- err
	}()
	defer func() { cancel(); release(); <-done }()
	require.Eventually(t, func() bool {
		s.checkpointMu.Lock()
		defer s.checkpointMu.Unlock()
		return s.checkpointing[starting] == directory
	}, time.Second, time.Millisecond)
	_, err = s.Checkpoint(context.Background(), &runtime.CheckpointRequest{ID: id, CheckpointDir: directory, TimeoutSeconds: 10})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}
