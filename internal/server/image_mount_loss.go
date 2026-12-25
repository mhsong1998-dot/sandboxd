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

package server

import (
	"context"
	"sync"
	"time"

	runtime "github.com/inclusionAI/sandboxd/api/runtime/v1"
	"github.com/inclusionAI/sandboxd/config"
	svc "github.com/inclusionAI/sandboxd/pkg/runtime"
	"github.com/inclusionAI/sandboxd/pkg/sandbox"
	"github.com/sirupsen/logrus"
	"k8s.io/client-go/util/workqueue"
)

func handlesNydusRootLoss(runtimeName string) bool {
	return runtimeName == config.RuntimeNameRunc || runtimeName == config.RuntimeNameRunsc
}

func (h *sandboxService) startImageMountLossWorker() func() {
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[*sandbox.Sandbox]())
	ctx, cancel := context.WithCancel(context.Background())
	var workers sync.WaitGroup
	for range 4 {
		workers.Go(func() {
			for {
				sb, shutdown := queue.Get()
				if shutdown {
					return
				}
				stopCtx, stop := context.WithTimeout(ctx, 3*time.Second)
				err := h.stopSandboxAfterImageMountLoss(stopCtx, sb)
				stop()
				if err != nil && ctx.Err() == nil {
					logrus.WithError(err).WithField("sandbox_id", sb.Metadata.GetID()).Warn("stop sandbox after Nydus root mount loss")
					queue.AddRateLimited(sb)
				} else {
					queue.Forget(sb)
				}
				queue.Done(sb)
			}
		})
	}
	h.imageMod.SetNydusMountLossHandler(func(path string) {
		for _, sb := range h.nydusRootUsers(path) {
			queue.Add(sb)
		}
	})
	return func() {
		h.imageMod.SetNydusMountLossHandler(nil)
		cancel()
		queue.ShutDown()
		workers.Wait()
	}
}

// Capture concrete sandbox attempts while the image manager's write lease
// blocks Starts on this root. After a remount the same path can serve new
// attempts, so the worker must not rediscover its targets by path.
func (h *sandboxService) nydusRootUsers(path string) []*sandbox.Sandbox {
	var affected []*sandbox.Sandbox
	h.fsMgr.mu.Lock()
	defer h.fsMgr.mu.Unlock()
	for id, root := range h.fsMgr.sandboxRootfs {
		if root == nil || root.RootFS == nil || root.RootFS.Config().SrcType != runtime.RootfsSrcType_IMAGE ||
			root.RootFS.Path() != path {
			continue
		}
		if sb, err := h.sandboxManager.Get(id); err == nil && handlesNydusRootLoss(sb.Metadata.GetRuntimeHandler()) {
			affected = append(affected, sb)
		}
	}
	return affected
}

func (h *sandboxService) stopSandboxAfterImageMountLoss(ctx context.Context, sb *sandbox.Sandbox) error {
	handler, _ := h.serviceHandler.Get(sb.Metadata.GetRuntimeHandler())
	stopper, ok := handler.(svc.ImageMountLossStopper)
	if !ok {
		return nil
	}
	return h.sandboxManager.StopForImageMountLoss(ctx, sb, func() error {
		return stopper.StopForImageMountLoss(ctx, sb.Metadata.GetID())
	})
}
