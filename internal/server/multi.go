package server

import "github.com/acneism/casketdb/internal/bitcask"

var transactionCommands = map[string]command{
	"multi":   {arity: 1, kind: kindConn, acl: catFast | catTransaction, conn: cmdMulti, inMulti: true},
	"exec":    {arity: 1, kind: kindConn, acl: catTransaction, conn: cmdExec, inMulti: true},
	"discard": {arity: 1, kind: kindConn, acl: catFast | catTransaction, conn: cmdDiscard, inMulti: true},
	"watch":   {arity: -2, kind: kindConn, acl: catFast | catTransaction, conn: cmdWatch, inMulti: true},
	"unwatch": {arity: 1, kind: kindConn, acl: catFast | catTransaction, conn: cmdUnwatch, inMulti: true},
}

type queued struct {
	cmd  command
	args [][]byte
}

const execACLChanged = "NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. " +
	"This command is no longer allowed for the following reason: "

type execDenial struct {
	index          int
	reason, object string
}

func runQueue(tx *bitcask.Tx, queue []queued) (arrayReply, error) {
	results := make(arrayReply, 0, len(queue))
	for _, q := range queue {
		r, err := q.cmd.tx(tx, q.args)
		if err != nil {
			return nil, err
		}
		results = append(results, r)
	}
	return results, nil
}

func (c *client) resetMulti() {
	c.multi, c.dirty, c.queue, c.watched = false, false, nil, nil
	c.multiCaching = 0
}

func cmdMulti(s *Server, c *client, args [][]byte) reply {
	if c.multi {
		return errorReply("ERR MULTI calls can not be nested")
	}
	c.multi = true
	return okReply
}

func cmdDiscard(s *Server, c *client, args [][]byte) reply {
	if !c.multi {
		return errorReply("ERR DISCARD without MULTI")
	}
	c.resetMulti()
	return okReply
}

func cmdWatch(s *Server, c *client, args [][]byte) reply {
	if c.multi {
		return errorReply("ERR WATCH inside MULTI is not allowed")
	}
	keys := allArgs.extract(args, nil)
	err := s.view(bitcask.Keys(keys...), func(tx *bitcask.Tx) error {
		if c.watched == nil {
			c.watched = make(map[string]bitcask.Version)
		}
		for _, key := range keys {
			if _, ok := c.watched[key]; !ok {
				c.watched[key] = tx.Version(key)
			}
		}
		return nil
	})
	if err != nil {
		return storageError(err)
	}
	return okReply
}

func cmdUnwatch(s *Server, c *client, args [][]byte) reply {
	if c.multi {
		cmd := commands["unwatch"]
		cmd.tx = func(*bitcask.Tx, [][]byte) (reply, error) { return okReply, nil }
		c.queue = append(c.queue, queued{cmd: cmd, args: args})
		return statusReply("QUEUED")
	}
	c.watched = nil
	return okReply
}

func cmdExec(s *Server, c *client, args [][]byte) reply {
	if !c.multi {
		return errorReply("ERR EXEC without MULTI")
	}
	queue, watched, dirty, caching := c.queue, c.watched, c.dirty, c.multiCaching
	c.resetMulti()
	if dirty {
		return errorReply("EXECABORT Transaction discarded because of previous errors.")
	}
	var keys []string
	writes, global := false, false
	for _, q := range queue {
		keys = q.cmd.keys.extract(q.args, keys)
		writes = writes || q.cmd.kind == kindWrite
		global = global || q.cmd.global
	}
	for key := range watched {
		keys = append(keys, key)
	}
	scope := bitcask.Keys(keys...)
	if global {
		scope = bitcask.All()
	}
	var results arrayReply
	var revoked []execDenial
	aborted := false
	run := func(tx *bitcask.Tx) error {
		for key, v := range watched {
			if tx.Version(key) != v {
				aborted = true
				return nil
			}
		}
		results = make(arrayReply, len(queue))
		revoked = revoked[:0]
		for i := range queue {
			q := &queue[i]
			if reason, object := c.user.perms.Load().denied(q.cmd, q.args); reason != "" {
				revoked = append(revoked, execDenial{i, reason, object})
				continue
			}
			r, err := q.cmd.tx(tx, q.args)
			if err != nil {
				return err
			}
			results[i] = r
		}
		if err := tx.Err(); err != nil {
			return err
		}
		if s.tracking.active.Load() != 0 {
			for i, r := range results {
				if r != nil {
					s.trackRead(c, queue[i].cmd, queue[i].args, caching)
				}
			}
		}
		return nil
	}
	var err error
	if writes {
		err = s.update(scope, run)
	} else {
		err = s.view(scope, run)
	}
	switch {
	case err != nil:
		return storageError(err)
	case aborted:
		return nullArrayReply{}
	}
	for _, d := range revoked {
		s.aclLog.add(d.reason, d.object, c.user.name, "multi", c)
		if d.reason == "command" {
			results[d.index] = errorReply(execACLChanged + "no permission to execute the command or subcommand")
		} else {
			results[d.index] = errorReply(execACLChanged + "no permission to touch the specified keys")
		}
	}
	s.processed.Add(int64(len(queue) - len(revoked)))
	return results
}
