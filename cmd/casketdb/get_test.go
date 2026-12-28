package main

import (
	"strings"
	"testing"
	"time"
)

func TestGetReadBarrier(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a three-node cluster")
	}
	h := newHarness(t)
	leader := h.waitLeader()
	if _, err := h.pool.one(leader.client, "SET", "k", "before"); err != nil {
		t.Fatal(err)
	}
	for _, peer := range h.live() {
		if peer != leader {
			h.net.block(leader.id, peer.id)
			h.net.block(peer.id, leader.id)
		}
	}
	defer h.net.heal()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		v, err := h.pool.one(leader.client, "GET", "k")
		if *faultReads != "local" && err != nil && strings.HasPrefix(err.Error(), "TRYAGAIN No leader confirmed") {
			return
		}
		if err != nil || v != "before" {
			t.Fatalf("GET on isolated node = %v, %v", v, err)
		}
		if *faultReads == "local" {
			return
		}
	}
	t.Fatal("GET kept serving local data without a quorum")
}
