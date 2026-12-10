// Copyright (c) 2026 Ant Group Corporation.
// SPDX-License-Identifier: Apache-2.0

package sandbox

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	runtime "github.com/inclusionAI/sandboxd/api/runtime/v1"
	"github.com/inclusionAI/sandboxd/config"
	svc "github.com/inclusionAI/sandboxd/pkg/runtime"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/stretchr/testify/require"
)

func TestUpdateSpecPublishesIndependentSnapshot(t *testing.T) {
	m, err := NewManager(t.TempDir(), cmap.New[svc.Handler](), make(chan bool, 1), nil, 10)
	require.NoError(t, err)
	t.Cleanup(m.Stop)
	require.NoError(t, m.StoreMetadata("mount-test", &runtime.SandboxMetadata{ID: "mount-test", RuntimeHandler: "runsc"}))
	before, err := m.Get("mount-test")
	require.NoError(t, err)
	updated := *before.Spec
	updated.Mounts = []specs.Mount{{Type: "erofs", Source: "/images/b2.erofs", Destination: "/tools/b2", Options: []string{"ro"}}}
	require.NoError(t, m.UpdateSpec(context.Background(), "mount-test", &updated))
	after, err := m.Get("mount-test")
	require.NoError(t, err)
	require.NotSame(t, before, after)
	require.Same(t, before.Status, after.Status)
	require.Same(t, before.Metadata, after.Metadata)
	require.Empty(t, before.Spec.Mounts)
	updated.Mounts[0].Options[0] = "rw"
	require.Equal(t, "ro", after.Spec.Mounts[0].Options[0])
	data, err := os.ReadFile(filepath.Join(after.PATH, config.SandboxSpecFile))
	require.NoError(t, err)
	var saved specs.Spec
	require.NoError(t, json.Unmarshal(data, &saved))
	require.Equal(t, after.Spec.Mounts, saved.Mounts)
}

func TestUpdateSpecFailureDoesNotPublish(t *testing.T) {
	m, err := NewManager(t.TempDir(), cmap.New[svc.Handler](), make(chan bool, 1), nil, 10)
	require.NoError(t, err)
	t.Cleanup(m.Stop)
	require.NoError(t, m.StoreMetadata("mount-test", &runtime.SandboxMetadata{ID: "mount-test", RuntimeHandler: "runsc"}))
	before, err := m.Get("mount-test")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, m.UpdateSpec(ctx, "mount-test", &specs.Spec{}), context.Canceled)
	after, err := m.Get("mount-test")
	require.NoError(t, err)
	require.Same(t, before, after)
}
