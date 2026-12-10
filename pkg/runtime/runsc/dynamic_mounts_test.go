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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/inclusionAI/sandboxd/pkg/errord"
	runtimecore "github.com/inclusionAI/sandboxd/pkg/runtime"
	"golang.org/x/sys/unix"
)

const dynamicTestID = "dynamic-test"

func dynamicTestClient(t *testing.T, serve func(*rpcClient) error) *Client {
	t.Helper()
	// Keep Unix socket paths below sun_path's limit, independent of test names.
	socketDir, err := os.MkdirTemp("", "dm-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(socketDir); err != nil {
			t.Error(err)
		}
	})
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(socketDir, "s"), Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	client := NewClient("/not-executed", t.TempDir())
	writeWaitTestState(t, client, dynamicTestID, listener.Addr().String())
	done := make(chan error, 1)
	go func() {
		conn, err := listener.AcceptUnix()
		if err != nil {
			done <- err
			return
		}
		file, err := conn.File()
		conn.Close()
		if err != nil {
			done <- err
			return
		}
		defer file.Close()
		done <- serve(&rpcClient{fd: int(file.Fd())})
	}()
	t.Cleanup(func() {
		listener.Close()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("control RPC test server did not finish")
		}
	})
	return client
}

func dynamicReadRequest(peer *rpcClient, method string, arg any) ([]*os.File, error) {
	request := struct {
		Method string          `json:"method"`
		Arg    json.RawMessage `json:"arg"`
	}{}
	files, err := peer.unmarshal(&request)
	if err != nil {
		return nil, err
	}
	if request.Method != method {
		closeAll(files)
		return nil, fmt.Errorf("method = %q, want %q", request.Method, method)
	}
	if err := json.Unmarshal(request.Arg, arg); err != nil {
		closeAll(files)
		return nil, err
	}
	return files, nil
}

func dynamicReplyMounts(peer *rpcClient, mounts []runtimecore.Mount) error {
	var id string
	files, err := dynamicReadRequest(peer, "containerManager.Mounts", &id)
	defer closeAll(files)
	if err != nil {
		return err
	}
	if id != dynamicTestID || len(files) != 0 {
		return fmt.Errorf("mount query = id %q, %d FDs", id, len(files))
	}
	return peer.marshal(&callResult{Success: true, Result: mounts}, nil)
}

func TestDynamicMountSendsReadOnlyImageFD(t *testing.T) {
	source := filepath.Join(t.TempDir(), "image.erofs")
	if err := os.WriteFile(source, []byte("image bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	client := dynamicTestClient(t, func(peer *rpcClient) error {
		if err := dynamicReplyMounts(peer, nil); err != nil {
			return err
		}
		var args struct{ ContainerID, Source, Destination, FsType string }
		files, err := dynamicReadRequest(peer, "containerManager.Mount", &args)
		if err != nil {
			return err
		}
		defer closeAll(files)
		if args.ContainerID != dynamicTestID || args.Source != source || args.Destination != "/data" || args.FsType != "erofs" || len(files) != 1 {
			return fmt.Errorf("mount args = %+v, FDs = %d", args, len(files))
		}
		flags, err := unix.FcntlInt(files[0].Fd(), unix.F_GETFL, 0)
		if err != nil || flags&unix.O_ACCMODE != unix.O_RDONLY {
			return fmt.Errorf("mount FD flags = %d, %v", flags, err)
		}
		data, err := io.ReadAll(files[0])
		if err != nil || string(data) != "image bytes" {
			return fmt.Errorf("mount FD data = %q, %v", data, err)
		}
		closeAll(files)
		files = nil
		return peer.marshal(&callResult{Success: true}, nil)
	})
	if err := (&Handler{runsc: client}).Mount(t.Context(), dynamicTestID, runtimecore.Mount{Source: source, Destination: "/data", Type: "erofs", Options: []string{"ro"}}); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if target, _ := os.Readlink(filepath.Join("/proc/self/fd", entry.Name())); target == source {
			t.Fatalf("mount source FD remains open: %s", entry.Name())
		}
	}
}

func TestDynamicUnmountQueriesLiveMountsFirst(t *testing.T) {
	client := dynamicTestClient(t, func(peer *rpcClient) error {
		if err := dynamicReplyMounts(peer, []runtimecore.Mount{{Destination: "/data", Type: "erofs", Options: []string{"ro"}}}); err != nil {
			return err
		}
		var args struct{ ContainerID, Destination string }
		files, err := dynamicReadRequest(peer, "containerManager.Unmount", &args)
		defer closeAll(files)
		if err != nil {
			return err
		}
		if args.ContainerID != dynamicTestID || args.Destination != "/data" || len(files) != 0 {
			return fmt.Errorf("unmount args = %+v, FDs = %d", args, len(files))
		}
		return peer.marshal(&callResult{Success: true}, nil)
	})
	if err := (&Handler{runsc: client}).Unmount(t.Context(), dynamicTestID, "/data"); err != nil {
		t.Fatal(err)
	}
}

func TestDynamicMountsReturnsRuntimeManagedList(t *testing.T) {
	want := []runtimecore.Mount{{Destination: "/proc", Type: "proc"}, {Source: "/images/current.erofs", Destination: "/data", Type: "erofs", Options: []string{"ro"}}}
	client := dynamicTestClient(t, func(peer *rpcClient) error { return dynamicReplyMounts(peer, want) })
	got, err := (&Handler{runsc: client}).Mounts(t.Context(), dynamicTestID)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("Mounts = %+v, %v; want %+v", got, err, want)
	}
}

func TestDynamicMountRejectsLegacySentryWithoutCallingMount(t *testing.T) {
	for _, operation := range []string{"mount", "unmount", "mounts"} {
		t.Run(operation, func(t *testing.T) {
			client := dynamicTestClient(t, func(peer *rpcClient) error {
				var id string
				files, err := dynamicReadRequest(peer, "containerManager.Mounts", &id)
				defer closeAll(files)
				if err != nil {
					return err
				}
				return peer.marshal(&callResult{Err: "unknown method"}, nil)
			})
			var err error
			switch operation {
			case "mount":
				err = client.Mount(t.Context(), dynamicTestID, runtimecore.Mount{Source: "/missing/image.erofs", Destination: "/data", Type: "erofs"})
			case "unmount":
				err = client.Unmount(t.Context(), dynamicTestID, "/data")
			case "mounts":
				_, err = client.Mounts(t.Context(), dynamicTestID)
			}
			if !errors.Is(err, errord.ErrNotImplemented) {
				t.Fatalf("legacy %s = %v", operation, err)
			}
		})
	}
}

func TestDynamicMountUnknownMethodMappingIsExact(t *testing.T) {
	client := dynamicTestClient(t, func(peer *rpcClient) error {
		var id string
		files, err := dynamicReadRequest(peer, "containerManager.Mounts", &id)
		defer closeAll(files)
		if err != nil {
			return err
		}
		return peer.marshal(&callResult{Err: "backend error: unknown method details"}, nil)
	})
	if _, err := client.Mounts(t.Context(), dynamicTestID); err == nil || errors.Is(err, errord.ErrNotImplemented) {
		t.Fatalf("non-protocol error mapped to unsupported: %v", err)
	}
}

func TestDynamicUnmountRemoteRefusalsAreConfirmed(t *testing.T) {
	for _, tc := range []struct {
		message string
		class   error
	}{
		{"device or resource busy", errord.ErrFailedPrecondition},
		{"destination already has a mount", errord.ErrFailedPrecondition},
		{"invalid argument", errord.ErrInvalidArgument},
		{"destination must be an absolute, clean path: \"relative\"", errord.ErrInvalidArgument},
		{"no such file or directory", errord.ErrNotFound},
		{"container spec not found for \"missing\"", errord.ErrNotFound},
	} {
		t.Run(tc.message, func(t *testing.T) {
			client := dynamicTestClient(t, func(peer *rpcClient) error {
				if err := dynamicReplyMounts(peer, nil); err != nil {
					return err
				}
				var args dynamicUnmountArgs
				files, err := dynamicReadRequest(peer, "containerManager.Unmount", &args)
				defer closeAll(files)
				if err != nil {
					return err
				}
				return peer.marshal(&callResult{Err: tc.message}, nil)
			})
			if err := client.Unmount(t.Context(), dynamicTestID, "/data"); !errors.Is(err, tc.class) {
				t.Fatalf("explicit refusal = %v; want %v", err, tc.class)
			}
		})
	}
}

func TestDynamicMountLostReplyIsUnconfirmed(t *testing.T) {
	source := filepath.Join(t.TempDir(), "image.erofs")
	if err := os.WriteFile(source, []byte("image"), 0600); err != nil {
		t.Fatal(err)
	}
	client := dynamicTestClient(t, func(peer *rpcClient) error {
		if err := dynamicReplyMounts(peer, nil); err != nil {
			return err
		}
		var args dynamicMountArgs
		files, err := dynamicReadRequest(peer, "containerManager.Mount", &args)
		closeAll(files)
		// The mutation was received, but no outcome is returned to the caller.
		return err
	})
	err := client.Mount(t.Context(), dynamicTestID, runtimecore.Mount{Source: source, Destination: "/data", Type: "erofs"})
	if !errors.Is(err, io.EOF) || errors.Is(err, errord.ErrFailedPrecondition) {
		t.Fatalf("lost reply must remain an unknown outcome: %v", err)
	}
}

type dynamicErrorRPC struct{ err error }

func (c dynamicErrorRPC) Call(string, any, any) error { return c.err }
func (c dynamicErrorRPC) Close() error                { return nil }

func TestDynamicMountLocalErrorsAreUnconfirmed(t *testing.T) {
	for _, cause := range []error{io.EOF, context.Canceled, context.DeadlineExceeded, errors.New("invalid argument")} {
		err := callDynamicMount(t.Context(), dynamicErrorRPC{err: cause}, "containerManager.Mount", nil, nil)
		if !errors.Is(err, cause) || errors.Is(err, errord.ErrFailedPrecondition) || errors.Is(err, errord.ErrInvalidArgument) || errors.Is(err, errord.ErrNotImplemented) {
			t.Fatalf("local error %v was classified as a remote refusal: %v", cause, err)
		}
	}
}

func TestDynamicMountRejectsInvalidArguments(t *testing.T) {
	valid := runtimecore.Mount{Source: "/images/current.erofs", Destination: "/data", Type: "erofs"}
	for _, tc := range []struct {
		name  string
		alter func(*runtimecore.Mount)
	}{
		{"relative source", func(m *runtimecore.Mount) { m.Source = "image.erofs" }},
		{"unclean source", func(m *runtimecore.Mount) { m.Source = "/images/../image.erofs" }},
		{"nul source", func(m *runtimecore.Mount) { m.Source = "/images/current\x00.erofs" }},
		{"relative target", func(m *runtimecore.Mount) { m.Destination = "data" }},
		{"root target", func(m *runtimecore.Mount) { m.Destination = "/" }},
		{"unclean target", func(m *runtimecore.Mount) { m.Destination = "/data/" }},
		{"nul target", func(m *runtimecore.Mount) { m.Destination = "/data\x00" }},
		{"other filesystem", func(m *runtimecore.Mount) { m.Type = "bind" }},
		{"writable", func(m *runtimecore.Mount) { m.Options = []string{"rw"} }},
		{"unimplemented option", func(m *runtimecore.Mount) { m.Options = []string{"ro", "nodev"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mount := *valid.DeepCopy()
			tc.alter(&mount)
			err := NewClient("/not-executed", t.TempDir()).Mount(t.Context(), dynamicTestID, mount)
			if !errors.Is(err, errord.ErrInvalidArgument) {
				t.Fatalf("invalid mount = %v", err)
			}
		})
	}
}

func TestDynamicMountSourceMustBeRegular(t *testing.T) {
	for _, kind := range []string{"directory", "fifo", "symlink"} {
		t.Run(kind, func(t *testing.T) {
			source := filepath.Join(t.TempDir(), "source")
			var err error
			switch kind {
			case "directory":
				err = os.Mkdir(source, 0700)
			case "fifo":
				err = unix.Mkfifo(source, 0600)
			case "symlink":
				target := filepath.Join(t.TempDir(), "image.erofs")
				err = os.WriteFile(target, []byte("image"), 0600)
				if err == nil {
					err = os.Symlink(target, source)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			client := dynamicTestClient(t, func(peer *rpcClient) error { return dynamicReplyMounts(peer, nil) })
			if err := client.Mount(t.Context(), dynamicTestID, runtimecore.Mount{Source: source, Destination: "/data", Type: "erofs"}); !errors.Is(err, errord.ErrInvalidArgument) {
				t.Fatalf("%s source = %v", kind, err)
			}
		})
	}
}

func TestDynamicUnmountRejectsInvalidArguments(t *testing.T) {
	for _, target := range []string{"", "relative", "/", "/data/", "/data\x00"} {
		t.Run(target, func(t *testing.T) {
			if err := NewClient("/not-executed", t.TempDir()).Unmount(t.Context(), dynamicTestID, target); !errors.Is(err, errord.ErrInvalidArgument) {
				t.Fatalf("invalid unmount = %v", err)
			}
		})
	}
}

func TestDynamicMountHandlerWithoutClientCapability(t *testing.T) {
	handler := &Handler{}
	if err := handler.Mount(t.Context(), dynamicTestID, runtimecore.Mount{}); !errors.Is(err, errord.ErrNotImplemented) {
		t.Fatalf("unsupported mount = %v", err)
	}
	if err := handler.Unmount(t.Context(), dynamicTestID, "/data"); !errors.Is(err, errord.ErrNotImplemented) {
		t.Fatalf("unsupported unmount = %v", err)
	}
	if _, err := handler.Mounts(t.Context(), dynamicTestID); !errors.Is(err, errord.ErrNotImplemented) {
		t.Fatalf("unsupported query = %v", err)
	}
}

func TestDynamicMountsCancellation(t *testing.T) {
	seen := make(chan struct{})
	client := dynamicTestClient(t, func(peer *rpcClient) error {
		var id string
		files, err := dynamicReadRequest(peer, "containerManager.Mounts", &id)
		defer closeAll(files)
		if err != nil {
			return err
		}
		close(seen)
		_, err = peer.unmarshal(&clientCall{})
		if !errors.Is(err, io.EOF) {
			return fmt.Errorf("canceled connection = %v", err)
		}
		return nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := client.Mounts(ctx, dynamicTestID); done <- err }()
	select {
	case <-seen:
	case err := <-done:
		t.Fatalf("query returned before cancellation: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("query was not received")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled query = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("query did not observe cancellation")
	}
}
