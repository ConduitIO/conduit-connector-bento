// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package bento

import (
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
	if err := exec.Command("docker", "info").Run(); err != nil { //nolint:gosec // fixed arguments
		if os.Getenv("CI") != "" {
			t.Fatalf("conformance tests need Docker in CI: %v", err)
		}
		t.Skipf("Docker is not available: %v", err)
	}
}

func docker(t testing.TB, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput() //nolint:gosec // test helper; the caller fixes the arguments
	if err != nil {
		t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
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
func startContainer(t testing.TB, prefix, image string, ports, options, command []string) *container {
	t.Helper()
	c := &container{name: randomName("bento-" + prefix), containerPorts: ports}
	args := []string{"run", "-d", "--name", c.name}
	for _, p := range ports {
		args = append(args, "-p", "127.0.0.1::"+p)
	}
	args = append(args, options...)
	args = append(args, image)
	args = append(args, command...)
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", c.name).Run() }) //nolint:gosec // test helper
	docker(t, args...)
	return c
}

// addr returns the host address (127.0.0.1:port) a container port is published
// on. It is read again after a restart, because Docker may pick another port.
func (c *container) addr(t testing.TB, port string) string {
	t.Helper()
	out := docker(t, "port", c.name, port+"/tcp")
	// "127.0.0.1:49153" possibly followed by more lines
	line, _, _ := strings.Cut(out, "\n")
	return strings.TrimSpace(line)
}

// kill sends SIGKILL to the container's main process.
func (c *container) kill(t testing.TB) { t.Helper(); docker(t, "kill", "--signal", "KILL", c.name) }

// stop sends SIGTERM and waits for the process to exit.
func (c *container) stop(t testing.TB) { t.Helper(); docker(t, "stop", "-t", "30", c.name) }

func (c *container) start(t testing.TB) { t.Helper(); docker(t, "start", c.name) }
