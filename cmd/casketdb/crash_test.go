package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/acneism/casketdb/internal/bitcask"
)

// Kill the server after the last ACK, without SAVE or a graceful shutdown.
// The OS page cache survives this test; it does not simulate a power failure.
func TestStandaloneCrashRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("starts and kills standalone servers")
	}
	bin := *faultBin
	if bin == "" {
		bin = buildBinary(t)
	}
	// The four consecutive suffixes cover all four logs under FNV-1a.
	keys := []string{"key0", "key1", "key2", "key3"}
	var sets [][]string
	mset := []string{"MSET"}
	for pass := range 4 {
		for _, k := range keys {
			v := fmt.Sprintf("\x00%s:%d\r\n", k, pass)
			sets = append(sets, []string{"SET", k, v})
			if pass == 3 {
				mset = append(mset, k, v)
			}
		}
	}
	for _, policy := range []string{"everysec", "always"} {
		for _, cmds := range [][][]string{sets, {mset}} {
			t.Run(policy+"/"+cmds[0][0], func(t *testing.T) {
				dir := t.TempDir()
				crashAfterAck(t, bin, dir, policy, cmds)
				db, err := bitcask.Open(dir, bitcask.DefaultOptions())
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if n := db.Len(); n != len(keys) {
					t.Fatalf("recovered %d keys, want %d", n, len(keys))
				}
				for _, k := range keys {
					got, ok, err := db.GetString(k)
					want := "\x00" + k + ":3\r\n"
					if err != nil || !ok || string(got) != want {
						t.Fatalf("recovered %s = %q, %t, %v; want %q", k, got, ok, err, want)
					}
				}
			})
		}
	}
}

func crashAfterAck(t *testing.T, bin, dir, policy string, cmds [][]string) {
	t.Helper()
	addr := freePorts(t, 1)[0]
	cmd := exec.Command(bin, "-dir", dir, "-addr", addr, "-logs", "4", "-appendfsync", policy, "-merge-interval", "0")
	cmd.Env = slices.DeleteFunc(os.Environ(), func(s string) bool {
		return strings.HasPrefix(strings.ToUpper(s), "CASKETDB_")
	})
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		if t.Failed() {
			t.Log(log.String())
		}
	}()
	pool := newRespPool()
	defer pool.close()
	deadline := time.Now().Add(10 * time.Second)
	for {
		reply, err := pool.one(addr, "INFO")
		if errors.Is(err, errNotSent) && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		info, ok := reply.(string)
		if err != nil || !ok || !strings.Contains(info, fmt.Sprintf("\r\nprocess_id:%d\r\n", cmd.Process.Pid)) ||
			!strings.Contains(info, "\r\nappendfsync:"+policy+"\r\n") || !strings.Contains(info, "\r\nbitcask_logs:4\r\n") {
			t.Fatalf("unexpected standalone server: %v, %v", reply, err)
		}
		break
	}
	replies, err := pool.do(addr, cmds...)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range replies {
		if v != "OK" {
			t.Fatalf("command %d: got %v, want OK", i, v)
		}
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &exit) {
		t.Fatalf("expected killed process, got %v", err)
	}
}
