package server

import (
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

func TestListTransactionsRecovery(t *testing.T) {
	for seed := uint64(1); seed <= 8; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			dir := t.TempDir()
			srv, db, addr := startServer(t, dir)
			defer func() { stopServer(t, srv, db) }()
			c := dial(t, addr)
			rng := rand.New(rand.NewPCG(seed, seed+811))
			keys := []string{"a", "b", "c"}
			values := []string{"", "x", "y", "z", "\x00binary", strings.Repeat("L", 65)}
			model := make(map[string][]string)
			for _, k := range keys {
				for i := range 180 {
					v := values[rng.IntN(len(values))]
					if i%3 == 0 {
						v = fmt.Sprint(i)
					}
					model[k] = append(model[k], v)
				}
				c.expect(int64(len(model[k])), append([]string{"RPUSH", k}, model[k]...)...)
			}
			check := func() {
				t.Helper()
				for _, k := range keys {
					c.expect(int64(len(model[k])), "LLEN", k)
					c.expect(strs(model[k]...), "LRANGE", k, "0", "-1")
				}
			}
			for step := range 500 {
				var batch strings.Builder
				batch.WriteString(encode("MULTI"))
				want := make([]any, 8)
				for i := range want {
					cmd, result := listModelCommand(rng, model, keys, values)
					batch.WriteString(encode(cmd...))
					want[i] = result
				}
				batch.WriteString(encode("EXEC"))
				if _, err := io.WriteString(c.conn, batch.String()); err != nil {
					t.Fatal(err)
				}
				c.expectRead(status("OK"))
				for range want {
					c.expectRead(status("QUEUED"))
				}
				c.expectRead(want)
				if step%20 == 0 {
					check()
				}
				if step == 150 || step == 300 {
					check()
					if err := db.Merge(); err != nil {
						t.Fatal(err)
					}
					check()
					stopServer(t, srv, db)
					srv, db, addr = startServer(t, dir)
					c = dial(t, addr)
					check()
				}
			}
			check()
		})
	}
}

func listModelCommand(rng *rand.Rand, model map[string][]string, keys, values []string) ([]string, any) {
	k, v := keys[rng.IntN(len(keys))], values[rng.IntN(len(values))]
	l := model[k]
	n := len(l)
	switch op := rng.IntN(11); op {
	case 0:
		model[k] = slices.Insert(l, 0, v)
		return []string{"LPUSH", k, v}, int64(n + 1)
	case 1:
		model[k] = append(l, v)
		return []string{"RPUSH", k, v}, int64(n + 1)
	case 2, 3, 4:
		cmd, i := []string{"LPOP", k}, 0
		switch op {
		case 3:
			cmd[0], i = "RPOP", n-1
		case 4:
			dirs := []string{"LEFT", "RIGHT"}
			cmd = []string{"LMOVE", k, keys[rng.IntN(len(keys))], dirs[rng.IntN(2)], dirs[rng.IntN(2)]}
			if cmd[3] == "RIGHT" {
				i = n - 1
			}
		}
		if n == 0 {
			return cmd, nil
		}
		out := l[i]
		model[k] = slices.Delete(l, i, i+1)
		if op == 4 {
			dst := cmd[2]
			if cmd[4] == "LEFT" {
				model[dst] = slices.Insert(model[dst], 0, out)
			} else {
				model[dst] = append(model[dst], out)
			}
		}
		return cmd, out
	case 5:
		if n > 0 {
			i := rng.IntN(n)
			l[i] = v
			return []string{"LSET", k, fmt.Sprint(i - n), v}, status("OK")
		}
	case 6:
		if n > 0 {
			pivot := l[rng.IntN(n)]
			i, side := slices.Index(l, pivot), "BEFORE"
			if rng.IntN(2) == 1 {
				i++
				side = "AFTER"
			}
			model[k] = slices.Insert(l, i, v)
			return []string{"LINSERT", k, side, pivot, v}, int64(n + 1)
		}
	case 7:
		count := rng.IntN(5) - 2
		limit := count
		if count < 0 {
			slices.Reverse(l)
			limit = -count
		}
		removed := 0
		kept := slices.DeleteFunc(l, func(x string) bool {
			if x != v || (limit != 0 && removed == limit) {
				return false
			}
			removed++
			return true
		})
		if count < 0 {
			slices.Reverse(kept)
		}
		model[k] = kept
		return []string{"LREM", k, fmt.Sprint(count), v}, int64(removed)
	case 8:
		if n > 0 {
			lo, hi := rng.IntN(min(n, 4)), n-1-rng.IntN(min(n, 4))
			model[k] = l[lo:max(lo, hi+1)]
			return []string{"LTRIM", k, fmt.Sprint(lo), fmt.Sprint(hi)}, status("OK")
		}
	case 9:
		found := []any{}
		for i := n - 1; i >= 0; i-- {
			if l[i] == v {
				found = append(found, int64(i))
			}
		}
		return []string{"LPOS", k, v, "RANK", "-1", "COUNT", "0"}, found
	}
	return []string{"LLEN", k}, int64(n)
}
