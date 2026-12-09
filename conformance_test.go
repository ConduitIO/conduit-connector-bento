// Copyright © 2026 Meroxa, Inc.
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

package bento

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// Real-system conformance tests start the system behind a component in Docker
// with the docker CLI, so they need no compose file and run the same on a laptop
// and in CI. Without Docker they are skipped, except when CI is set: a skipped
// conformance test would let an entry stay in the manifest without its evidence.

func requireDocker(t *testing.T) {
	t.Helper()
	if err := exec.CommandContext(t.Context(), "docker", "info").Run(); err != nil { //nolint:gosec // fixed arguments
		if os.Getenv("CI") != "" {
			t.Fatalf("conformance tests need Docker in CI: %v", err)
		}
		t.Skipf("Docker is not available: %v", err)
	}
}

func docker(tb testing.TB, args ...string) string {
	tb.Helper()
	out, err := exec.CommandContext(tb.Context(), "docker", args...).CombinedOutput() //nolint:gosec // test helper; the caller fixes the arguments
	if err != nil {
		tb.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func randomName(prefix string) string {
	b := make([]byte, 5)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

// container is a Docker container the test owns.
type container struct {
	name string
	// containerPorts are the published ports, in order.
	containerPorts []string
}

// startContainer runs image with each of ports published on a random loopback
// port. options go before the image name (volumes, environment), command after
// it. The container is removed when the test ends.
func startContainer(tb testing.TB, prefix, image string, ports, options, command []string) *container {
	tb.Helper()
	c := &container{name: randomName("bento-" + prefix), containerPorts: ports}
	args := make([]string, 0, 4+2*len(ports)+len(options)+1+len(command))
	args = append(args, "run", "-d", "--name", c.name)
	for _, p := range ports {
		args = append(args, "-p", "127.0.0.1::"+p)
	}
	args = append(args, options...)
	args = append(args, image)
	args = append(args, command...)
	// The test's own context is canceled by the time cleanups run.
	tb.Cleanup(func() { _ = exec.CommandContext(context.Background(), "docker", "rm", "-f", c.name).Run() }) //nolint:gosec // test helper
	docker(tb, args...)
	return c
}

// addr returns the host address (127.0.0.1:port) a container port is published
// on. It is read again after a restart, because Docker may pick another port.
func (c *container) addr(tb testing.TB, port string) string {
	tb.Helper()
	out := docker(tb, "port", c.name, port+"/tcp")
	// "127.0.0.1:49153" possibly followed by more lines
	line, _, _ := strings.Cut(out, "\n")
	return strings.TrimSpace(line)
}

// kill sends SIGKILL to the container's main process.
func (c *container) kill(tb testing.TB) { tb.Helper(); docker(tb, "kill", "--signal", "KILL", c.name) }

// stop sends SIGTERM and waits for the process to exit.
func (c *container) stop(tb testing.TB) { tb.Helper(); docker(tb, "stop", "-t", "30", c.name) }

func (c *container) start(tb testing.TB) { tb.Helper(); docker(tb, "start", c.name) }
