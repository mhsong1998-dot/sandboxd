// Copyright (c) 2026 Ant Group Corporation.
// SPDX-License-Identifier: Apache-2.0

package sandbox

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"

	"github.com/inclusionAI/sandboxd/config"
	"github.com/inclusionAI/sandboxd/internal/util"
	"github.com/inclusionAI/sandboxd/pkg/errord"
	specs "github.com/opencontainers/runtime-spec/specs-go"
)

// UpdateSpec persists and publishes a detached specification without changing
// the sandbox's lifecycle status or invalidating snapshots held by readers.
// The caller serializes this update with the corresponding runtime operation.
func (m *Manager) UpdateSpec(ctx context.Context, id string, spec *specs.Spec) error {
	if spec == nil {
		return fmt.Errorf("nil sandbox specification: %w", errord.ErrInvalidArgument)
	}
	release, err := m.statusLocks.Acquire(ctx, id)
	if err != nil {
		return err
	}
	defer release()
	current, err := m.Get(id)
	if err != nil {
		return err
	}
	data, err := json.Marshal(spec)
	if err != nil {
		return fmt.Errorf("encode sandbox specification: %w", err)
	}
	var detached specs.Spec
	if err := json.Unmarshal(data, &detached); err != nil {
		return fmt.Errorf("copy sandbox specification: %w", err)
	}
	if err := util.AtomicWriteFileDurable(filepath.Join(current.PATH, config.SandboxSpecFile), data, 0600); err != nil {
		return fmt.Errorf("persist sandbox specification: %w", err)
	}
	updated := *current
	updated.Spec = &detached
	m.sandboxes.Set(id, &updated)
	return nil
}
