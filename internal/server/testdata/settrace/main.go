// Run from the module root with go run ./internal/server/testdata/settrace.
// Only the child benchmark sees the instrumentation, via a temporary Go overlay.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func main() {
	n := flag.Int("n", 400000, "number of SET commands per depth")
	race := flag.Bool("race", false, "build the benchmark with the race detector")
	flag.Parse()
	if *n < 1 || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*n, *race); err != nil {
		log.Fatal(err)
	}
}

func run(n int, race bool) error {
	dir, err := os.MkdirTemp("", "casketdb-settrace-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	// Fail closed if an instrumentation site has moved or become ambiguous.
	edits := map[string][][2]string{
		"server/server.go": {
			{"if len(batch) == 1 || !c.canBatch() {", "bitcask.TraceWidth(s.db, len(batch))\n\tif len(batch) == 1 || !c.canBatch() {"},
		},
		"bitcask/tx.go": {
			{"waits, err := db.update(scope, fn)", `trace := currentTrace(db)
	var span setSpan
	if trace != nil { fn = span.wrap(fn) }
	waits, err := db.update(scope, fn)`},
			{"return db.await(waits)", `if trace != nil { return trace.await(span, waits) }
	return db.await(waits)`},
		},
		"bitcask/group.go": {
			{"g.db.writes.Add(1)", `g.db.writes.Add(1)
		if trace := currentTrace(g.db); trace != nil { trace.drain(g.id, j-i) }`},
		},
		"server/set_bench_test.go": {
			{"b.ResetTimer()", "bitcask.TraceStart(db)\n\tb.ResetTimer()"},
			{"after := db.Stats()", `after := db.Stats()
	b.Logf("DIAG %s", bitcask.TraceFinish(db, b.N, depth, clients, after.Writes-before.Writes))`},
		},
	}
	root, err := filepath.Abs("internal")
	if err != nil {
		return err
	}
	replace := make(map[string]string)
	for name, changes := range edits {
		path := filepath.Join(root, name)
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		src := string(data)
		for _, change := range changes {
			if strings.Count(src, change[0]) != 1 {
				return fmt.Errorf("%s: expected one trace site at %q", name, change[0])
			}
			src = strings.Replace(src, change[0], change[1], 1)
		}
		replace[path] = filepath.Join(dir, filepath.Base(path))
		if err := os.WriteFile(replace[path], []byte(src), 0o600); err != nil {
			return err
		}
	}
	replace[filepath.Join(root, "bitcask/settrace.go")] = filepath.Join(root, "server/testdata/settrace/bitcask/probe.go")
	data, err := json.Marshal(map[string]any{"Replace": replace})
	if err != nil {
		return err
	}
	overlay := filepath.Join(dir, "overlay.json")
	if err := os.WriteFile(overlay, data, 0o600); err != nil {
		return err
	}
	cmd := exec.Command("go", "test", "-overlay="+overlay, fmt.Sprintf("-race=%t", race), "-run=^$", "-cpu=4",
		"-bench=^BenchmarkServerSetWorkingSet$/^everysec$/^clients=50$/^pipeline=(1|4|16|64)$", fmt.Sprintf("-benchtime=%dx", n), "./internal/server")
	cmd.Env = append(os.Environ(), "CASKETDB_BENCH_SET=1")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}
