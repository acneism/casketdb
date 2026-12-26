package bitcask

import "time"

const (
	expireShardsPerCycle = 16
	expireCycleBudget    = time.Millisecond
	expireBatchBytes     = 1 << 20
)

func (db *DB) SetExpiryWriter(write func(Scope, func(*Tx) error) error) {
	if write == nil {
		db.expiryWriter.Store(nil)
	} else {
		db.expiryWriter.Store(&write)
	}
}

func (db *DB) expireCycle() {
	writer := db.expiryWriter.Load()
	if db.opts.DeferExpiry && writer == nil {
		return
	}
	start := time.Now()
	scanned, checked, expired, size := 0, 0, 0, 0
	var victims []string
	for range numShards {
		i := db.expireCursor
		db.expireCursor = (i + 1) % numShards
		if db.closed.Load() {
			return
		}
		s := &db.kd.shards[i]
		s.mu.RLock()
		if s.ttl != 0 {
			scanned++
			now := db.nowMs()
			for key, e := range s.m {
				if e.expireAt == 0 {
					continue
				}
				checked++
				if e.expired(now) {
					if db.opts.DeferExpiry && len(victims) > 0 && size+len(key)+16 > expireBatchBytes {
						size = expireBatchBytes
						break
					}
					victims = append(victims, key)
					expired++
					size += len(key) + 16
					if db.opts.DeferExpiry && size >= expireBatchBytes {
						break
					}
				}
			}
		}
		s.mu.RUnlock()
		if !db.opts.DeferExpiry && len(victims) > 0 {
			s.mu.Lock()
			now := db.nowMs()
			for _, key := range victims {
				if s.m[key].expired(now) {
					db.expireKey(s, key)
				}
			}
			s.mu.Unlock()
			victims = victims[:0]
		}
		if size >= expireBatchBytes || time.Since(start) > expireCycleBudget || scanned >= expireShardsPerCycle && expired*4 <= checked {
			break
		}
	}
	if len(victims) > 0 {
		_ = (*writer)(Keys(victims...), func(tx *Tx) error {
			for _, key := range victims {
				s := db.kd.shard(key)
				if _, pending := tx.proposed(s, key); !pending && s.m[key].expired(tx.now) {
					tx.stage(key, pendingOp{deleted: true})
				}
			}
			return nil
		})
	}
}

func (db *DB) expireKey(s *shard, key string) {
	s.remove(key)
	db.expiredKeys.Add(1)
	if fn := db.onWrite.Load(); fn != nil {
		(*fn)(key)
	}
}
