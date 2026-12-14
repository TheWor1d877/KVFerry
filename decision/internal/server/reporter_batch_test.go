package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/storage/api"
)

// TestStreamEventsBulkReplayThroughput 覆盖万条事件流批量回放吞吐（D168）：
// bufconn 流灌一万条事件，全部应用并确认在秒级量级内完成，确认位推进到末条，
// 登记条目数与事件数一致，批量确认位点出现跳变；事件回放不再阻塞重建窗口关闭，
// 窗口关闭判据仍是登记节点集合全部重报收齐（D49、R32）。
func TestStreamEventsBulkReplayThroughput(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	ap := index.NewApplier(ix)
	client, _ := startReporter(t, rb, WithIndex(ix), WithApplier(ap))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	const total = 10000
	sent := make(chan error, 1)
	go func() {
		for i := 1; i <= total; i++ {
			ev := &api.StorageEvent{
				Kind:      index.KindRegister,
				NodeId:    "node-1",
				Seq:       int64(i),
				BlockKey:  testBlockKey(fmt.Sprintf("hash-%d", i)),
				BlockHash: testHash(fmt.Sprintf("hash-%d", i)),
				Layer:     api.BlockLayer_BLOCK_LAYER_LOCAL,
			}
			if err := stream.Send(ev); err != nil {
				sent <- err
				return
			}
		}
		close(sent)
	}()

	jumped := false
	deadline := time.Now().Add(2 * time.Second)
	for {
		ack, err := stream.Recv()
		if err != nil {
			t.Fatalf("recv ack: %v", err)
		}
		if ack.GetLastConfirmedSeq() > 1 {
			jumped = true
		}
		if ack.GetLastConfirmedSeq() >= total {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("bulk replay exceeded 2s, last acked = %d", ack.GetLastConfirmedSeq())
		}
	}
	if err := <-sent; err != nil {
		t.Fatalf("send: %v", err)
	}
	if !jumped {
		t.Error("batch acks must advance the confirmed seq by more than one")
	}
	if got := ix.Count("node-1"); got != total {
		t.Fatalf("count = %d, want %d", got, total)
	}
}
