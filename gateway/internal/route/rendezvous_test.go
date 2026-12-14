package route

import (
	"fmt"
	"testing"
)

func TestPickStableAcrossCallsAndNodeOrder(t *testing.T) {
	nodes := []string{"10.0.0.1:8000", "10.0.0.2:8000", "10.0.0.3:8000"}
	reordered := []string{nodes[2], nodes[0], nodes[1]}

	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("session-%d", i)
		first := Pick(key, nodes)
		if first == "" {
			t.Fatalf("Pick(%q) returned empty node", key)
		}
		if got := Pick(key, nodes); got != first {
			t.Fatalf("Pick(%q) repeat = %q, want %q", key, got, first)
		}
		if got := Pick(key, reordered); got != first {
			t.Fatalf("Pick(%q) with reordered nodes = %q, want %q", key, got, first)
		}
	}
}

func TestPickEmptyNodes(t *testing.T) {
	if got := Pick("session-1", nil); got != "" {
		t.Fatalf("Pick(nil) = %q, want empty", got)
	}
	if got := Pick("session-1", []string{}); got != "" {
		t.Fatalf("Pick(empty) = %q, want empty", got)
	}
}

func TestPickMinimalMigrationOnRemove(t *testing.T) {
	nodes := []string{"10.0.0.1:8000", "10.0.0.2:8000", "10.0.0.3:8000"}
	const sessions = 3000

	baseline := make(map[string]string, sessions)
	counts := make(map[string]int, len(nodes))
	for i := 0; i < sessions; i++ {
		key := fmt.Sprintf("session-%d", i)
		node := Pick(key, nodes)
		baseline[key] = node
		counts[node]++
	}
	for _, node := range nodes {
		if counts[node] == 0 {
			t.Fatalf("node %q received no sessions; cannot verify minimal migration", node)
		}
	}

	for removedIdx, removed := range nodes {
		remaining := make([]string, 0, len(nodes)-1)
		for i, node := range nodes {
			if i != removedIdx {
				remaining = append(remaining, node)
			}
		}
		for key, before := range baseline {
			after := Pick(key, remaining)
			if before == removed {
				if after == removed || after == "" {
					t.Fatalf("key %q after removing %q = %q, want remaining node", key, removed, after)
				}
				continue
			}
			if after != before {
				t.Fatalf("key %q migrated from %q to %q after removing unrelated %q", key, before, after, removed)
			}
		}
	}
}

func TestPickMinimalMigrationOnAdd(t *testing.T) {
	before := []string{"10.0.0.1:8000", "10.0.0.2:8000"}
	const added = "10.0.0.3:8000"
	nodes := []string{"10.0.0.1:8000", "10.0.0.2:8000", added}
	const sessions = 3000

	moved := 0
	for i := 0; i < sessions; i++ {
		key := fmt.Sprintf("session-%d", i)
		oldNode := Pick(key, before)
		newNode := Pick(key, nodes)
		if newNode == oldNode {
			continue
		}
		if newNode != added {
			t.Fatalf("key %q moved from %q to %q after adding %q, want only moved to added node", key, oldNode, newNode, added)
		}
		moved++
	}
	if moved == 0 {
		t.Fatal("adding a node moved no sessions")
	}
}

func TestPickFallbackKeysDistribute(t *testing.T) {
	nodes := []string{"10.0.0.1:8000", "10.0.0.2:8000", "10.0.0.3:8000"}
	const fallbackKeys = 600

	counts := make(map[string]int, len(nodes))
	for i := 0; i < fallbackKeys; i++ {
		key := fmt.Sprintf("req-%d", i)
		counts[Pick(key, nodes)]++
	}
	for _, node := range nodes {
		if counts[node] == 0 {
			t.Errorf("node %q received no fallback keys; distribution too skewed", node)
		}
	}
	if Pick("", nodes) == "" {
		t.Fatal("Pick with empty key and non-empty nodes returned empty node")
	}
}

func TestPickDuplicateNodes(t *testing.T) {
	nodes := []string{"10.0.0.1:8000", "10.0.0.1:8000", "10.0.0.2:8000"}
	got := Pick("session-1", nodes)
	if got != "10.0.0.1:8000" && got != "10.0.0.2:8000" {
		t.Fatalf("Pick with duplicate nodes = %q, want one of node addresses", got)
	}
}
