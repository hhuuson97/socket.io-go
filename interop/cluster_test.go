//go:build interop

package interop

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Tests a cluster made of a socket.io-go server and a Node.js server (js/server.mjs with
// @socket.io/redis-streams-adapter) that share a Redis stream. The JS side (js/cluster.test.mjs)
// connects to both with socket.io-client.
func TestClusterWithNodeServer(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	jsDir, err := filepath.Abs("js")
	if err != nil {
		t.Fatal(err)
	}

	redisClient, redisAddr := newRedisClient(t)
	stream := fmt.Sprintf("sio-interop-cluster-%d", time.Now().UnixNano())

	goServer := startServer(t, redisClient, stream, true)
	nodeServer := startJSServer(t, "REDIS_URL=redis://"+redisAddr, "STREAM_NAME="+stream)

	ctx, cancel := context.WithTimeout(context.Background(), jsTestTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "--test", "--test-reporter=spec", "cluster.test.mjs")
	cmd.Dir = jsDir
	cmd.Env = append(os.Environ(), "GO_SERVER_URL="+goServer, "NODE_SERVER_URL="+nodeServer)
	output, err := cmd.CombinedOutput()
	t.Logf("node output:\n%s", output)
	if err != nil {
		t.Fatalf("cluster tests failed: %v", err)
	}
}
