// Copyright (c) 2026 Ant Group Corporation.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"strings"

	runtime "github.com/inclusionAI/sandboxd/api/runtime/v1"
	"github.com/inclusionAI/sandboxd/internal/util"
	"github.com/inclusionAI/sandboxd/pkg/errord"
	svc "github.com/inclusionAI/sandboxd/pkg/runtime"
	"github.com/inclusionAI/sandboxd/pkg/sandbox"
	specs "github.com/opencontainers/runtime-spec/specs-go"
)

const mountIntentFile = "mount-operation.json"

// A single write-ahead intent belongs to this sandbox, not to a task catalog.
// A transport failure never proves that the live runtime rejected a mutation.
type mountIntent struct {
	Target string       `json:"target"`
	Before *specs.Mount `json:"before,omitempty"`
	After  *specs.Mount `json:"after,omitempty"`
	// Rejected records a terminal runtime refusal before any follow-up query.
	// A daemon restart must not turn a confirmed busy result into uncertainty.
	Rejected bool `json:"rejected,omitempty"`
}

func validMountTarget(target string) bool {
	return target != "/" && path.IsAbs(target) && path.Clean(target) == target && !strings.ContainsRune(target, '\x00')
}

func normalizeDynamicMount(m *runtime.Mount) (svc.Mount, error) {
	if m == nil || m.Type != "erofs" || !validMountTarget(m.Target) {
		return svc.Mount{}, fmt.Errorf("local EROFS mount and canonical non-root target required: %w", errord.ErrInvalidArgument)
	}
	source, ok := m.Source.(*runtime.Mount_HostPath)
	if !ok || !filepath.IsAbs(source.HostPath) || filepath.Clean(source.HostPath) != source.HostPath || strings.ContainsRune(source.HostPath, '\x00') {
		return svc.Mount{}, fmt.Errorf("canonical absolute host_path required: %w", errord.ErrInvalidArgument)
	}
	if len(m.Options) > 1 || (len(m.Options) == 1 && m.Options[0] != "ro") {
		return svc.Mount{}, fmt.Errorf("dynamic EROFS supports only ro: %w", errord.ErrInvalidArgument)
	}
	return svc.Mount{Source: source.HostPath, Destination: m.Target, Type: "erofs", Options: []string{"ro"}}, nil
}

func coreMount(m specs.Mount) svc.Mount {
	return svc.Mount{Type: m.Type, Source: m.Source, Destination: m.Destination, Options: append([]string(nil), m.Options...)}
}

func sameMount(a, b *specs.Mount) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return reflect.DeepEqual(coreMount(*a), coreMount(*b))
}

func findOCIMount(mounts []specs.Mount, target string) (*specs.Mount, error) {
	var found *specs.Mount
	for _, mount := range mounts {
		if mount.Destination != target {
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("ambiguous mount target %s: %w", target, errord.ErrFailedPrecondition)
		}
		copy := mount
		found = &copy
	}
	return found, nil
}

func liveMount(mounts []svc.Mount, target string) (*specs.Mount, error) {
	var found *specs.Mount
	for _, mount := range mounts {
		if mount.Destination != target {
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("ambiguous live mount target %s: %w", target, errord.ErrFailedPrecondition)
		}
		found = &specs.Mount{Type: mount.Type, Source: mount.Source, Destination: mount.Destination, Options: append([]string(nil), mount.Options...)}
	}
	return found, nil
}

func (h *sandboxService) dynamicMountSandbox(id string) (*sandbox.Sandbox, svc.DynamicMountHandler, error) {
	sb, err := h.sandboxManager.Get(id)
	if err != nil {
		return nil, nil, err
	}
	if sb.Metadata == nil || sb.Spec == nil || sb.Status == nil || sb.Status.Get().State() != runtime.SandboxState_SANDBOX_STATE_RUNNING {
		return nil, nil, fmt.Errorf("sandbox %s is not running: %w", id, errord.ErrFailedPrecondition)
	}
	handler, ok := h.serviceHandler.Get(sb.Metadata.RuntimeHandler)
	if !ok {
		return nil, nil, errord.ErrNotImplemented
	}
	dynamic, ok := handler.(svc.DynamicMountHandler)
	if !ok {
		return nil, nil, fmt.Errorf("runtime %s has no dynamic mount support: %w", sb.Metadata.RuntimeHandler, errord.ErrNotImplemented)
	}
	return sb, dynamic, nil
}

func readMountIntent(root string) (*mountIntent, error) {
	f, err := os.Open(filepath.Join(root, mountIntentFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > 65536 {
		return nil, fmt.Errorf("invalid mount intent: %w", errord.ErrFailedPrecondition)
	}
	var intent mountIntent
	decoder := json.NewDecoder(io.LimitReader(f, 65537))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&intent); err != nil {
		return nil, fmt.Errorf("decode mount intent: %w", err)
	}
	if !validMountTarget(intent.Target) || (intent.Before == nil && intent.After == nil) {
		return nil, fmt.Errorf("invalid mount intent target: %w", errord.ErrFailedPrecondition)
	}
	for _, m := range []*specs.Mount{intent.Before, intent.After} {
		if m != nil && (m.Destination != intent.Target || m.Type != "erofs") {
			return nil, fmt.Errorf("invalid mount intent filesystem: %w", errord.ErrFailedPrecondition)
		}
	}
	return &intent, nil
}

func writeMountIntent(root string, intent *mountIntent) error {
	data, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	return util.AtomicWriteFileDurable(filepath.Join(root, mountIntentFile), data, 0600)
}

// reconcileMountIntent never resubmits a mutation. After a timeout, observing
// Before is inconclusive: the old RPC may still execute. Only After proves the
// requested effect, unless the caller received a definitive completion/rejection.
func (h *sandboxService) reconcileMountIntent(ctx context.Context, sb *sandbox.Sandbox, handler svc.DynamicMountHandler, completed bool) (bool, error) {
	intent, err := readMountIntent(sb.PATH)
	if err != nil || intent == nil {
		return false, err
	}
	actual, err := handler.Mounts(ctx, sb.Metadata.ID)
	if err != nil {
		return false, fmt.Errorf("mount outcome cannot be confirmed: %w", err)
	}
	current, err := liveMount(actual, intent.Target)
	if err != nil {
		return false, err
	}
	applied := sameMount(current, intent.After)
	if !applied && (!(completed || intent.Rejected) || !sameMount(current, intent.Before)) {
		return false, fmt.Errorf("mount outcome for %s is unconfirmed; query again or delete the sandbox: %w", intent.Target, errord.ErrFailedPrecondition)
	}
	chosen := intent.Before
	if applied {
		chosen = intent.After
	}
	updated := *sb.Spec
	updated.Mounts = make([]specs.Mount, 0, len(sb.Spec.Mounts)+1)
	replaced := false
	for _, m := range sb.Spec.Mounts {
		if m.Destination != intent.Target {
			updated.Mounts = append(updated.Mounts, m)
			continue
		}
		if chosen != nil && !replaced {
			updated.Mounts = append(updated.Mounts, *chosen)
			replaced = true
		}
	}
	if chosen != nil && !replaced {
		updated.Mounts = append(updated.Mounts, *chosen)
	}
	if !reflect.DeepEqual(updated.Mounts, sb.Spec.Mounts) {
		if err := h.sandboxManager.UpdateSpec(ctx, sb.Metadata.ID, &updated); err != nil {
			return false, err
		}
	}
	if err := os.Remove(filepath.Join(sb.PATH, mountIntentFile)); err != nil {
		return false, err
	}
	if err := util.SyncDirectory(sb.PATH); err != nil {
		return false, err
	}
	return applied, nil
}

func definitiveMountResult(err error) bool {
	return err == nil || errors.Is(err, errord.ErrFailedPrecondition) || errors.Is(err, errord.ErrInvalidArgument) || errors.Is(err, errord.ErrNotFound) || errors.Is(err, errord.ErrAlreadyExists) || errors.Is(err, errord.ErrPermissionDenied) || errors.Is(err, errord.ErrNotImplemented)
}

func (h *sandboxService) reconcilePendingMount(ctx context.Context, id string) error {
	sb, err := h.sandboxManager.Get(id)
	if err != nil {
		return err
	}
	intent, err := readMountIntent(sb.PATH)
	if err != nil || intent == nil {
		return err
	}
	sb, handler, err := h.dynamicMountSandbox(id)
	if err != nil {
		return err
	}
	_, err = h.reconcileMountIntent(ctx, sb, handler, false)
	return err
}

func (h *sandboxService) mountRequestLock(ctx context.Context, id string) (func(), error) {
	if strings.TrimSpace(id) == "" {
		return nil, fmt.Errorf("sandbox ID required: %w", errord.ErrInvalidArgument)
	}
	if h.rebootGate != nil {
		if !h.rebootGate.enter() {
			return nil, errord.ErrUnavailable
		}
	}
	release, err := h.mutationLocks.Acquire(ctx, id)
	if err != nil {
		if h.rebootGate != nil {
			h.rebootGate.leave()
		}
		return nil, err
	}
	return func() {
		release()
		if h.rebootGate != nil {
			h.rebootGate.leave()
		}
	}, nil
}

func (h *sandboxService) Mount(ctx context.Context, request *runtime.MountRequest) (*runtime.MountResponse, error) {
	if request == nil {
		return nil, errord.ToGRPC(errord.ErrInvalidArgument)
	}
	mount, err := normalizeDynamicMount(request.Mount)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	release, err := h.mountRequestLock(ctx, request.SandboxID)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	defer release()
	if err := h.reconcilePendingMount(ctx, request.SandboxID); err != nil {
		return nil, errord.ToGRPC(err)
	}
	sb, handler, err := h.dynamicMountSandbox(request.SandboxID)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	actual, err := handler.Mounts(ctx, request.SandboxID)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	current, err := liveMount(actual, mount.Destination)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	before, err := findOCIMount(sb.Spec.Mounts, mount.Destination)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	if !sameMount(before, current) {
		return nil, errord.ToGRPCf(errord.ErrFailedPrecondition, "runtime mount configuration changed outside sandboxd")
	}
	after := &specs.Mount{Type: mount.Type, Source: mount.Source, Destination: mount.Destination, Options: mount.Options}
	if current != nil {
		if sameMount(current, after) {
			return &runtime.MountResponse{}, nil
		}
		return nil, errord.ToGRPCf(errord.ErrAlreadyExists, "target %s already mounted", mount.Destination)
	}
	if err := writeMountIntent(sb.PATH, &mountIntent{Target: mount.Destination, Before: before, After: after}); err != nil {
		return nil, errord.ToGRPC(err)
	}
	callErr := handler.Mount(ctx, request.SandboxID, mount)
	if err := recordMountRejection(sb.PATH, callErr); err != nil {
		return nil, errord.ToGRPC(errors.Join(callErr, err))
	}
	applied, confirmErr := h.reconcileMountIntent(ctx, sb, handler, definitiveMountResult(callErr))
	if callErr != nil || confirmErr != nil {
		return nil, errord.ToGRPC(errors.Join(callErr, confirmErr))
	}
	if !applied {
		return nil, errord.ToGRPCf(errord.ErrFailedPrecondition, "runtime did not attach the requested mount")
	}
	return &runtime.MountResponse{}, nil
}

func (h *sandboxService) Unmount(ctx context.Context, request *runtime.UnmountRequest) (*runtime.UnmountResponse, error) {
	if request == nil || !validMountTarget(request.Target) {
		return nil, errord.ToGRPC(errord.ErrInvalidArgument)
	}
	release, err := h.mountRequestLock(ctx, request.SandboxID)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	defer release()
	if err := h.reconcilePendingMount(ctx, request.SandboxID); err != nil {
		return nil, errord.ToGRPC(err)
	}
	sb, handler, err := h.dynamicMountSandbox(request.SandboxID)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	actual, err := handler.Mounts(ctx, request.SandboxID)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	current, err := liveMount(actual, request.Target)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	before, err := findOCIMount(sb.Spec.Mounts, request.Target)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	if !sameMount(before, current) {
		return nil, errord.ToGRPCf(errord.ErrFailedPrecondition, "runtime mount configuration changed outside sandboxd")
	}
	if current == nil {
		return &runtime.UnmountResponse{}, nil
	}
	if current.Type != "erofs" {
		return nil, errord.ToGRPCf(errord.ErrFailedPrecondition, "target is not a managed EROFS mount")
	}
	if err := writeMountIntent(sb.PATH, &mountIntent{Target: request.Target, Before: before}); err != nil {
		return nil, errord.ToGRPC(err)
	}
	callErr := handler.Unmount(ctx, request.SandboxID, request.Target)
	if err := recordMountRejection(sb.PATH, callErr); err != nil {
		return nil, errord.ToGRPC(errors.Join(callErr, err))
	}
	applied, confirmErr := h.reconcileMountIntent(ctx, sb, handler, definitiveMountResult(callErr))
	if callErr != nil || confirmErr != nil {
		return nil, errord.ToGRPC(errors.Join(callErr, confirmErr))
	}
	if !applied {
		return nil, errord.ToGRPCf(errord.ErrFailedPrecondition, "runtime did not detach the requested mount")
	}
	return &runtime.UnmountResponse{}, nil
}

func (h *sandboxService) GetMounts(ctx context.Context, request *runtime.GetMountsRequest) (*runtime.GetMountsResponse, error) {
	if request == nil {
		return nil, errord.ToGRPC(errord.ErrInvalidArgument)
	}
	release, err := h.mountRequestLock(ctx, request.SandboxID)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	defer release()
	if err := h.reconcilePendingMount(ctx, request.SandboxID); err != nil {
		return nil, errord.ToGRPC(err)
	}
	_, handler, err := h.dynamicMountSandbox(request.SandboxID)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	actual, err := handler.Mounts(ctx, request.SandboxID)
	if err != nil {
		return nil, errord.ToGRPC(err)
	}
	response := &runtime.GetMountsResponse{}
	for _, m := range actual {
		response.Mounts = append(response.Mounts, &runtime.Mount{Type: m.Type, Target: m.Destination, Options: append([]string(nil), m.Options...), Source: &runtime.Mount_HostPath{HostPath: m.Source}})
	}
	return response, nil
}

func recordMountRejection(root string, result error) error {
	if result == nil || !definitiveMountResult(result) {
		return nil
	}
	intent, err := readMountIntent(root)
	if err != nil {
		return err
	}
	if intent == nil {
		return fmt.Errorf("mount intent disappeared: %w", errord.ErrFailedPrecondition)
	}
	intent.Rejected = true
	return writeMountIntent(root, intent)
}
