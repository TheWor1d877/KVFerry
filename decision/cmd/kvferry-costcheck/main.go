// kvferry-costcheck 是上卡前的账目预演：用决策进程同一套表与算术，按给定形态
// 输入算一次取回与重算两笔耗时，打印选中的动作。不连引擎、不连存储、不需要 GPU。
// 退出码 0 表示账目选取回，1 表示选重算或不可取回，2 表示表加载或覆盖校验失败。
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/costtable"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
)

func main() {
	root := flag.String("root", os.Getenv(costtable.EnvCostTableRoot), "表库根目录")
	version := flag.String("version", os.Getenv(costtable.EnvCostTableVersion), "声明版本")
	blocks := flag.Int("blocks", 32, "命中逻辑块数")
	shards := flag.Int("shards", 2, "每逻辑块分片数")
	blockBytes := flag.Int64("block-bytes", 8192, "单分片块字节")
	bytesPerToken := flag.Int64("bytes-per-token", 512, "每 token 字节")
	prefill := flag.Int("prefill", 517, "每步 prefill 段量")
	decode := flag.Int("decode", 0, "decode 批")
	inflight := flag.Int("inflight", 32, "本次决策拟发的在飞块数")
	queueDelayMs := flag.Float64("queue-delay-ms", 0, "请求携带的排队延迟，毫秒")
	inflightRatio := flag.Float64("inflight-ratio", 0, "在途取回带宽占用比例")
	path := flag.String("path", "tcp-remote", "来源层路径，取 t1 的行名")
	node := flag.String("node", "node-1", "来源节点名")
	replica := flag.String("replica", "replica-0", "请求携带的副本标识")
	require := flag.String("require", "tcp-remote", "覆盖校验必备的 T1 行，逗号分隔；空表示不校验")
	flag.Parse()

	tables, err := costtable.Load(*root, *version)
	if err != nil {
		fmt.Fprintf(os.Stderr, "表加载失败：%v\n", err)
		os.Exit(2)
	}
	var required []arbitrate.Path
	for _, p := range splitComma(*require) {
		required = append(required, arbitrate.Path(p))
	}
	if gaps := tables.Coverage(required...); len(gaps) > 0 {
		for _, g := range gaps {
			fmt.Fprintf(os.Stderr, "表覆盖缺口：%s\n", g)
		}
		os.Exit(2)
	}

	in := arbitrate.Input{
		PrefixKeys: make([]index.Key, *blocks),
		Blocks:     make([]arbitrate.HitBlock, *blocks),
		Snapshot: arbitrate.Snapshot{
			QueueDelaySec:  *queueDelayMs / 1e3,
			InflightRatio:  *inflightRatio,
			PrefillTokens:  *prefill,
			DecodeBatch:    *decode,
			InflightBlocks: *inflight,
		},
		FormChunked:   true,
		BytesPerToken: *bytesPerToken,
		ReplicaID:     *replica,
	}
	for i := 0; i < *blocks; i++ {
		key := index.Key{LayoutID: "0123456789abcdef", BlockHash: hashOf(i)}
		in.PrefixKeys[i] = key
		hits := make([]arbitrate.ShardHit, *shards)
		for s := 0; s < *shards; s++ {
			shard := key
			shard.TPRank = uint32(s)
			hits[s] = arbitrate.ShardHit{Key: shard, Replicas: []arbitrate.Replica{{Layer: arbitrate.Path(*path), Node: *node}}}
		}
		in.Blocks[i] = arbitrate.HitBlock{Key: key, Bytes: *blockBytes, Shards: hits}
	}

	d := arbitrate.New(tables).Decide(in)
	fmt.Printf("形态：%d 块 × %d 分片，块字节 %d，每 token 字节 %d，prefill %d，decode %d，在飞 %d，来源行 %s\n",
		*blocks, *shards, *blockBytes, *bytesPerToken, *prefill, *decode, *inflight, *path)
	fmt.Printf("快照：排队延迟 %.3f ms，在途占用 %.3f\n", *queueDelayMs, *inflightRatio)
	fmt.Printf("账目：取回 %.3f ms，重算 %.3f ms\n", d.RetrieveSec*1e3, d.RecomputeSec*1e3)
	switch d.Action {
	case arbitrate.ActionRetrieve:
		fmt.Println("结论：账目选取回，命中判据可成立")
	case arbitrate.ActionRecompute:
		fmt.Printf("结论：账目选重算，命中判据不成立；理由 %s\n", d.Reason)
		os.Exit(1)
	default:
		fmt.Println("结论：不可取回，命中判据不成立")
		os.Exit(1)
	}
}

// splitComma 把逗号分隔的参数拆成非空项。
func splitComma(s string) []string {
	var out []string
	cur := ""
	for _, r := range s {
		if r == ',' {
			if cur != "" {
				out = append(out, cur)
			}
			cur = ""
			continue
		}
		cur += string(r)
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}

// hashOf 生成第 i 个块的 64 位小写十六进制哈希，长度与真实块哈希对齐。
func hashOf(i int) string {
	const hexDigits = "0123456789abcdef"
	buf := make([]byte, 64)
	for j := range buf {
		buf[j] = '0'
	}
	v := i + 1
	for j := 63; j >= 0 && v > 0; j-- {
		buf[j] = hexDigits[v%16]
		v /= 16
	}
	return string(buf)
}
