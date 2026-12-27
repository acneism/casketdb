package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestACLSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	srv, db, addr := startServer(t, dir)
	admin := dial(t, addr)
	admin.expect(status("OK"), "ACL", "SETUSER", "carol", "on", ">pw", "~c:*", "+get")
	admin.expect(status("OK"), "CONFIG", "SET", "requirepass", "secret")
	stopServer(t, srv, db)

	srv, db, addr = startServer(t, dir)
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	c.expect(errReply("NOAUTH"), "GET", "c:1")
	c.expect(status("OK"), "AUTH", "carol", "pw")
	c.expect(nil, "GET", "c:1")
	c.expect(errReply("NOPERM"), "SET", "c:1", "v")
	d := dial(t, addr)
	d.expect(status("OK"), "AUTH", "secret")
	d.expect([]any{"carol", "default"}, "ACL", "USERS")
}

func TestACLChangesPreserveFunctions(t *testing.T) {
	dir := t.TempDir()
	var sha string
	func() {
		srv, db, addr := startServer(t, dir)
		defer stopServer(t, srv, db)
		c := dial(t, addr)
		sha = c.do("SCRIPT", "LOAD", "return 7").(string)
		c.expect("counter", "FUNCTION", "LOAD", counterLibrary)
		c.expect(int64(1), "FCALL", "nextval", "0")
		c.expect(status("OK"), "ACL", "SETUSER", "app", "on", ">pw", "+fcall")
		app := dial(t, addr)
		app.expect(status("OK"), "AUTH", "app", "pw")
		app.expect(int64(2), "FCALL", "nextval", "0")
		c.expect(status("OK"), "CONFIG", "SET", "requirepass", "saved")
		c.expect(int64(3), "FCALL", "nextval", "0")
		c.expect(int64(1), "ACL", "DELUSER", "app")
		c.expect(status("OK"), "FLUSHDB")
		c.expect(int64(4), "FCALL", "nextval", "0")
		c.expect(int64(7), "EVALSHA_RO", sha, "0")
	}()

	srv, db, addr := startServerWith(t, dir, Config{RequirePass: "ignored"})
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	c.expect(errReply("WRONGPASS"), "AUTH", "ignored")
	c.expect(status("OK"), "AUTH", "saved")
	c.expect([]any{"requirepass", ""}, "CONFIG", "GET", "requirepass")
	c.expect([]any{"default"}, "ACL", "USERS")
	c.expect(int64(1), "FCALL", "nextval", "0")
	c.expect(errReply("NOSCRIPT"), "EVALSHA_RO", sha, "0")
}

func TestStoredPasswordVisibility(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	c.expect(status("OK"), "CONFIG", "SET", "requirepass", "before")
	c.expect(status("OK"), "ACL", "SETUSER", "other", "off")
	c.expect([]any{"requirepass", "before"}, "CONFIG", "GET", "requirepass")
	c.expect(status("OK"), "ACL", "SETUSER", "default", "resetpass", ">after")
	c.expect([]any{"requirepass", ""}, "CONFIG", "GET", "requirepass")
}

func TestValidSystemImages(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	for _, cmd := range [][]string{{"FUNCTION", "LOAD", counterLibrary}, {"ACL", "SETUSER", "other", "off"}, {"FUNCTION", "FLUSH"}} {
		if r, failed := c.do(cmd...).(errReply); failed {
			t.Fatalf("%s: %s", cmd[1], r)
		}
		if err := ValidateSystem(db.System()); err != nil {
			t.Fatalf("after %s: %v", cmd[1], err)
		}
	}
}

func TestACLSystemWithoutUsers(t *testing.T) {
	dir := t.TempDir()
	func() {
		srv, db, addr := startServerWith(t, dir, Config{RequirePass: "initial"})
		defer stopServer(t, srv, db)
		c := dial(t, addr)
		c.expect(status("OK"), "AUTH", "initial")
		c.expect("counter", "FUNCTION", "LOAD", counterLibrary)
		functions := db.System()
		if storedUsers(functions) {
			t.Fatal("FUNCTION LOAD persisted the startup password")
		}
		c.expect(status("OK"), "ACL", "SETUSER", "app", "on", "nopass", "+get")
		c.expect(status("OK"), "CONFIG", "SET", "requirepass", "changed")
		if err := db.SetSystem(functions); err != nil {
			t.Fatal(err)
		}
		c.expect([]any{"default"}, "ACL", "USERS")
		c.expect([]any{"requirepass", "initial"}, "CONFIG", "GET", "requirepass")
		fresh := dial(t, addr)
		fresh.expect(errReply("WRONGPASS"), "AUTH", "changed")
		fresh.expect(status("OK"), "AUTH", "initial")
	}()

	srv, db, addr := startServerWith(t, dir, Config{RequirePass: "restart"})
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	c.expect(errReply("NOAUTH"), "PING")
	c.expect(status("OK"), "AUTH", "restart")
	c.expect(int64(1), "FCALL", "nextval", "0")
	c.expect(status("OK"), "ACL", "SETUSER", "app", "on")
	if err := db.SetSystem(nil); err != nil {
		t.Fatal(err)
	}
	c.expect([]any{"default"}, "ACL", "USERS")
	c.expect([]any{}, "FUNCTION", "LIST")
}

func TestACLLoadsWithInvalidFunctionEncoding(t *testing.T) {
	dir := t.TempDir()
	b, err := newUsers("saved").encode()
	if err != nil {
		t.Fatal(err)
	}
	bad := append([]byte(`{"functions":"!",`), b[1:]...)
	if err := os.WriteFile(filepath.Join(dir, "SYSTEM"), bad, 0o600); err != nil {
		t.Fatal(err)
	}

	srv, db, addr := startServer(t, dir)
	defer stopServer(t, srv, db)
	c := dial(t, addr)
	c.expect(errReply("NOAUTH"), "PING")
	c.expect(status("OK"), "AUTH", "saved")
	if !storedUsers(bad) {
		t.Fatal("invalid function encoding hid the stored users")
	}
	if err := db.SetSystem([]byte(`{"functions":"YmFk"}`)); err != nil {
		t.Fatal(err)
	}
	fresh := dial(t, addr)
	fresh.expect(errReply("NOAUTH"), "PING")
	fresh.expect(status("OK"), "AUTH", "saved")
}

func FuzzACLRules(f *testing.F) {
	f.Add("app\x00on\x00>pw\x00~app:*\x00+@read\x00-@dangerous\x00+set")
	f.Add("default\x00on\x00nopass\x00allkeys\x00allcommands\x00-flushdb\x00resetkeys\x00~a b")
	f.Add("ops\x00reset\x00#5e884898da28047151d0e56f8dc6292773603d0d6aabbdd62a11ef721d1542d8\x00<pw\x00+@all\x00-@write")
	f.Add("\xb6\x00~\xb6")
	f.Fuzz(func(t *testing.T, line string) {
		fields := strings.Split(line, "\x00")
		name, rules := fields[0], fields[1:]
		us := newUsers("")
		if us.setUser(name, rules) != "" {
			return
		}
		b, err := us.encode()
		if err != nil {
			t.Fatal(err)
		}
		loaded := newUsers("")
		if err := loaded.load(b); err != nil {
			t.Fatalf("user %q with rules %q stored as %s: %v", name, rules, b, err)
		}
		u := loaded.get(name)
		if u == nil {
			t.Fatalf("user %q stored as %s did not load", name, b)
		}
		if want, got := us.get(name).perms.Load().rules(), u.perms.Load().rules(); !slices.Equal(got, want) {
			t.Fatalf("user %q with rules %q: stored %q, loaded %q", name, rules, want, got)
		}
	})
}

func TestAudit(t *testing.T) {
	var log bytes.Buffer
	srv, db, addr := startServerWith(t, t.TempDir(), Config{Logger: slog.New(slog.NewTextHandler(&log, nil))})
	c := dial(t, addr)
	c.expect(status("OK"), "ACL", "SETUSER", "ops", "on", ">s3cret", "~*", "+@all")
	c.expect(status("OK"), "CONFIG", "SET", "requirepass", "pw")
	c.expect(errReply("WRONGPASS"), "AUTH", "ops", "nope")
	c.expect(status("OK"), "AUTH", "ops", "s3cret")
	c.expect(status("OK"), "FLUSHDB")
	c.expect(int64(0), "ACL", "DELUSER", "nobody")
	stopServer(t, srv, db)

	got := log.String()
	for _, want := range []string{
		`level=INFO msg="ACL user changed" component=audit user=default client=127.0.0.1:`,
		`target=ops rules="[on >*** ~* +@all]"`,
		`msg="config changed" component=audit user=default client=127.0.0.1:`,
		`level=WARN msg="AUTH failed" component=audit user=ops`,
		`level=INFO msg="AUTH succeeded" component=audit user=ops`,
		`msg="database flushed" component=audit user=ops`,
		`msg="ACL users deleted" component=audit user=ops client=127.0.0.1:`,
		`targets=[nobody] deleted=0`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("log has no %s:\n%s", want, got)
		}
	}
	if strings.Contains(got, "s3cret") || strings.Contains(got, "nope") {
		t.Fatalf("a password reached the log:\n%s", got)
	}
}

func TestACLExecRevocation(t *testing.T) {
	const changed = "NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: "
	const commandDenied = changed + "no permission to execute the command or subcommand"
	const keyDenied = changed + "no permission to touch the specified keys"
	const script = "return redis.call('SET', KEYS[1], 'changed')"
	for _, tt := range []struct {
		name, rule, message, reason, context, object string
		args                                         []string
	}{
		{"command", "-set", commandDenied, "command", "multi", "set", []string{"SET", "k", "changed"}},
		{"second key", "resetkeys", keyDenied, "key", "multi", "k", []string{"MSET", "ok:x", "changed", "k", "changed"}},
		{"unwatch", "-unwatch", commandDenied, "command", "multi", "unwatch", []string{"UNWATCH"}},
		{"eval", "-eval", commandDenied, "command", "multi", "eval", []string{"EVAL", script, "1", "k"}},
		{"eval key", "resetkeys", keyDenied, "key", "multi", "k", []string{"EVAL", "return 42", "1", "k"}},
		{"function", "-fcall", commandDenied, "command", "multi", "fcall", []string{"FCALL", "nextval", "0"}},
		{"lua", "-set", "ERR ACL failure in script:", "command", "lua", "set", []string{"EVAL", script, "1", "k"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv, db, addr := startServer(t, t.TempDir())
			defer stopServer(t, srv, db)
			admin, app := dial(t, addr), dial(t, addr)
			if tt.args[0] == "FCALL" {
				admin.expect("counter", "FUNCTION", "LOAD", counterLibrary)
			}
			admin.expect(status("OK"), "ACL", "SETUSER", "app", "on", "nopass", "~*", "+@all")
			app.expect(status("OK"), "AUTH", "app", "any")
			app.expect(status("OK"), "MULTI")
			app.expect(status("QUEUED"), tt.args...)
			app.expect(status("QUEUED"), "INCR", "ok:counter")
			admin.expect(status("OK"), "ACL", "SETUSER", "app", tt.rule, "~ok:*")
			got, _ := app.do("EXEC").([]any)
			if len(got) != 2 || got[1] != int64(1) {
				t.Fatalf("EXEC = %#v", got)
			}
			if e, ok := got[0].(errReply); !ok || !strings.HasPrefix(string(e), tt.message) {
				t.Errorf("EXEC[0] = %#v, want %q", got[0], tt.message)
			}
			admin.expect([]any{nil, nil, "1"}, "MGET", "k", "ok:x", "ok:counter")
			if tt.args[0] == "FCALL" {
				admin.expect(int64(1), "FCALL", "nextval", "0")
			}
			log, _ := admin.do("ACL", "LOG").([]any)
			if len(log) != 1 {
				t.Fatalf("ACL LOG = %#v", log)
			}
			e := log[0].([]any)
			if e[1] != int64(1) || e[3] != tt.reason || e[5] != tt.context || e[7] != tt.object || e[9] != "app" {
				t.Fatalf("unexpected ACL denial: %#v", e)
			}
		})
	}
}

func TestACLExecTracking(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	admin, app := dial(t, addr), resp3(t, addr)
	admin.expect(status("OK"), "ACL", "SETUSER", "app", "on", "nopass", "~*", "+@all")
	app.expect(status("OK"), "AUTH", "app", "any")
	app.expect(status("OK"), "CLIENT", "TRACKING", "ON", "OPTIN")
	app.expect(status("OK"), "CLIENT", "CACHING", "YES")
	app.expect(status("OK"), "MULTI")
	app.expect(status("QUEUED"), "MGET", "ok:x", "private")
	app.expect(status("QUEUED"), "GET", "ok:y")
	admin.expect(status("OK"), "ACL", "SETUSER", "app", "resetkeys", "~ok:*")
	got, _ := app.do("EXEC").([]any)
	if len(got) != 2 || got[1] != nil {
		t.Fatalf("EXEC = %#v", got)
	}
	if e, ok := got[0].(errReply); !ok || !strings.HasPrefix(string(e), "NOPERM") {
		t.Errorf("EXEC[0] = %#v, want NOPERM", got[0])
	}
	admin.expect(status("OK"), "SET", "private", "1")
	admin.expect(status("OK"), "SET", "ok:x", "1")
	admin.expect(status("OK"), "SET", "ok:y", "1")
	app.expectRead(respPush{"invalidate", strs("ok:y")})
	app.expect(status("PONG"), "PING")
}

func TestACLExecRetry(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	admin, app := dial(t, addr), dial(t, addr)
	admin.expect(status("OK"), "ACL", "SETUSER", "app", "on", "nopass", "~*", "+@all")
	app.expect(status("OK"), "AUTH", "app", "any")
	app.expect(status("OK"), "MULTI")
	app.expect(status("QUEUED"), "PING")
	app.expect(status("QUEUED"), "EVAL", "return redis.call('INCR', ARGV[1])", "0", "undeclared")
	admin.expect(status("OK"), "ACL", "SETUSER", "app", "-ping")
	got, _ := app.do("EXEC").([]any)
	if len(got) != 2 || got[1] != int64(1) {
		t.Fatalf("EXEC = %#v", got)
	}
	log, _ := admin.do("ACL", "LOG").([]any)
	if len(log) != 1 || log[0].([]any)[1] != int64(1) {
		t.Fatalf("want one denial after retry: %#v", log)
	}
}

func TestACLLog(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	admin := dial(t, addr)
	admin.expect(status("OK"), "ACL", "SETUSER", "bob", "on", ">pw", "~b:*", "+get", "+multi", "+discard")
	bob := dial(t, addr)
	bob.expect(errReply("WRONGPASS"), "AUTH", "bob", "wrong")
	bob.expect(status("OK"), "AUTH", "bob", "pw")
	bob.expect(errReply("NOPERM"), "GET", "a:1")
	bob.expect(errReply("NOPERM"), "GET", "a:1")
	bob.expect(status("OK"), "MULTI")
	bob.expect(errReply("NOPERM"), "SET", "b:1", "v")
	bob.expect(status("OK"), "DISCARD")

	log, _ := admin.do("ACL", "LOG").([]any)
	want := [][]any{
		{int64(1), "command", "multi", "set", "bob"},
		{int64(2), "key", "toplevel", "a:1", "bob"},
		{int64(1), "auth", "toplevel", "AUTH", "bob"},
	}
	if len(log) != len(want) {
		t.Fatalf("ACL LOG has %d entries, want %d: %#v", len(log), len(want), log)
	}
	for i, w := range want {
		e, _ := log[i].([]any)
		if len(e) != 20 {
			t.Fatalf("entry %d = %#v", i, e)
		}
		if got := []any{e[1], e[3], e[5], e[7], e[9]}; !slices.Equal(got, w) {
			t.Fatalf("entry %d = %#v, want %#v", i, got, w)
		}
	}
	if one, _ := admin.do("ACL", "LOG", "1").([]any); len(one) != 1 {
		t.Fatalf("ACL LOG 1 = %#v", one)
	}
	admin.expect(status("OK"), "ACL", "LOG", "RESET")
	admin.expect([]any{}, "ACL", "LOG")
}

func TestACL(t *testing.T) {
	srv, db, addr := startServer(t, t.TempDir())
	defer stopServer(t, srv, db)
	admin := dial(t, addr)
	admin.expect("default", "ACL", "WHOAMI")
	admin.expect(errReply("ERR Error in ACL SETUSER modifier 'bogus': Syntax error"), "ACL", "SETUSER", "alice", "on", "bogus")
	admin.expect(errReply("ERR Error in ACL SETUSER modifier '+nosuch'"), "ACL", "SETUSER", "alice", "+nosuch")
	admin.expect([]any{"default"}, "ACL", "USERS")
	admin.expect(status("OK"), "ACL", "SETUSER", "alice", "on", ">s3cret", "~app:*", "+@read", "-@dangerous", "+set", "+multi", "+exec")
	admin.expect([]any{"alice", "default"}, "ACL", "USERS")

	alice := dial(t, addr)
	alice.expect(errReply("WRONGPASS"), "AUTH", "alice", "wrong")
	alice.expect(status("OK"), "AUTH", "alice", "s3cret")
	alice.expect("alice", "ACL", "WHOAMI")
	alice.expect(status("OK"), "SET", "app:1", "v")
	alice.expect("v", "GET", "app:1")
	alice.expect(errReply("NOPERM No permissions to access a key"), "SET", "other", "v")
	alice.expect(errReply("NOPERM No permissions to access a key"), "MGET", "app:1", "other")
	alice.expect(errReply("NOPERM User alice has no permissions to run the 'del' command"), "DEL", "app:1")
	alice.expect(errReply("NOPERM User alice has no permissions to run the 'keys' command"), "KEYS", "*")
	alice.expect(errReply("NOPERM User alice has no permissions to run the 'acl' command"), "ACL", "USERS")

	if _, err := io.WriteString(alice.conn, encode("SET", "app:2", "a")+encode("SET", "other", "b")); err != nil {
		t.Fatal(err)
	}
	if got := alice.read(); got != status("OK") {
		t.Fatalf("pipelined allowed SET = %#v", got)
	}
	if got, _ := alice.read().(errReply); !strings.HasPrefix(string(got), "NOPERM") {
		t.Fatalf("pipelined denied SET = %#v", got)
	}

	alice.expect(status("OK"), "MULTI")
	alice.expect(errReply("NOPERM"), "SET", "other", "v")
	alice.expect(errReply("EXECABORT"), "EXEC")

	hash := sha256.Sum256([]byte("s3cret"))
	list, _ := admin.do("ACL", "LIST").([]any)
	alices, _ := list[0].(string)
	rules := strings.Fields(alices)
	if !strings.HasPrefix(alices, "user alice on #"+hex.EncodeToString(hash[:])+" ~app:* -@all ") ||
		!slices.Contains(rules, "+get") || !slices.Contains(rules, "+set") || slices.Contains(rules, "+keys") || slices.Contains(rules, "+del") ||
		!slices.Contains(list, any("user default on nopass ~* +@all")) {
		t.Fatalf("ACL LIST = %#v", list)
	}
	getuser, _ := admin.do("ACL", "GETUSER", "alice").([]any)
	if len(getuser) != 12 || getuser[5] == "+@all" || getuser[7] != "~app:*" {
		t.Fatalf("ACL GETUSER alice = %#v", getuser)
	}
	admin.expect(nil, "ACL", "GETUSER", "nobody")
	if cats, _ := admin.do("ACL", "CAT").([]any); !slices.Contains(cats, any("dangerous")) {
		t.Fatalf("ACL CAT = %#v", cats)
	}
	if strs, _ := admin.do("ACL", "CAT", "string").([]any); !slices.Contains(strs, any("get")) || slices.Contains(strs, any("del")) {
		t.Fatalf("ACL CAT string = %#v", strs)
	}
	admin.expect(errReply("ERR Unknown category"), "ACL", "CAT", "nosuch")

	admin.expect(status("OK"), "ACL", "SETUSER", "alice", "off")
	dial(t, addr).expect(errReply("WRONGPASS"), "AUTH", "alice", "s3cret")
	alice.expect("v", "GET", "app:1")

	admin.expect(errReply("ERR The 'default' user cannot be removed"), "ACL", "DELUSER", "default")
	admin.expect(int64(1), "ACL", "DELUSER", "alice", "nobody")
	if _, err := io.WriteString(alice.conn, encode("GET", "app:1")); err != nil {
		t.Fatal(err)
	}
	if _, err := alice.r.ReadByte(); err == nil {
		t.Fatal("a deleted user's connection stayed open")
	}

	admin.expect(status("OK"), "CONFIG", "SET", "requirepass", "pw")
	fresh := dial(t, addr)
	fresh.expect(errReply("NOAUTH"), "GET", "app:1")
	fresh.expect(status("OK"), "AUTH", "pw")
	fresh.expect("default", "ACL", "WHOAMI")
}
