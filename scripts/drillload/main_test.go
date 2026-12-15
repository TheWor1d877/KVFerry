package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	sapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// setSpecEnvs 注入口径四项的合法值，供单键变异用例作基线。
func setSpecEnvs(t *testing.T, blockBytes, bytesPerToken, precision, alignmentPad string) {
	t.Helper()
	t.Setenv(blockBytesEnv, blockBytes)
	t.Setenv(bytesPerTokenEnv, bytesPerToken)
	t.Setenv(precisionEnv, precision)
	t.Setenv(alignmentPadEnv, alignmentPad)
}

func TestSpecOfReadsAllFourEnvs(t *testing.T) {
	setSpecEnvs(t, "7340032", "114688", "fp16", "0")
	spec, err := specOf()
	if err != nil {
		t.Fatalf("specOf() err = %v, want nil", err)
	}
	if spec.GetBlockBytes() != 7340032 {
		t.Errorf("BlockBytes = %d, want 7340032", spec.GetBlockBytes())
	}
	if spec.GetKvPrecision() != "fp16" {
		t.Errorf("KvPrecision = %q, want fp16", spec.GetKvPrecision())
	}
	if spec.GetBytesPerToken() != 114688 {
		t.Errorf("BytesPerToken = %d, want 114688", spec.GetBytesPerToken())
	}
	if spec.GetAlignmentPad() != 0 {
		t.Errorf("AlignmentPad = %d, want 0", spec.GetAlignmentPad())
	}
}

func TestSpecOfMissingEachEnvFails(t *testing.T) {
	// 四键逐个置空：未设置（含空白）一律报错退 1 路径，不回落缺省值。
	for _, name := range []string{blockBytesEnv, bytesPerTokenEnv, precisionEnv, alignmentPadEnv} {
		setSpecEnvs(t, "7340032", "114688", "fp16", "0")
		t.Setenv(name, "")
		_, err := specOf()
		if err == nil {
			t.Fatalf("空值 %s 时 specOf() err = nil, want error", name)
		}
		if !strings.Contains(err.Error(), "未设置") {
			t.Errorf("空值 %s 时 err = %v, want 未设置", name, err)
		}
	}
}

func TestSpecOfInvalidValuesFail(t *testing.T) {
	cases := []struct {
		name        string
		blockBytes  string
		bytesPerTok string
		precision   string
		pad         string
		wantContain string
	}{
		{"块长为零", "0", "114688", "fp16", "0", "正整数"},
		{"块长为负", "-7340032", "114688", "fp16", "0", "正整数"},
		{"块长非数字", "abc", "114688", "fp16", "0", "正整数"},
		{"每token为零", "7340032", "0", "fp16", "0", "正整数"},
		{"每token非数字", "7340032", "xyz", "fp16", "0", "正整数"},
		{"精度非法", "7340032", "114688", "int4", "0", "取 fp16/bf16/fp32/fp8 之一"},
		{"精度空白", "7340032", "114688", "  ", "0", "未设置"},
		{"对齐为负", "7340032", "114688", "fp16", "-1", "非负整数"},
		{"对齐非数字", "7340032", "114688", "fp16", "pad", "非负整数"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setSpecEnvs(t, tc.blockBytes, tc.bytesPerTok, tc.precision, tc.pad)
			_, err := specOf()
			if err == nil {
				t.Fatalf("specOf() err = nil, want error containing %q", tc.wantContain)
			}
			if !strings.Contains(err.Error(), tc.wantContain) {
				t.Errorf("err = %v, want containing %q", err, tc.wantContain)
			}
		})
	}
}

// ---- 已知答案探针逐字节比对 ----

func TestExpectedBlockByteWrapsPast255(t *testing.T) {
	// 期望字节与 cmdSeed 写块口径一致：第 i 块整块字节为 byte(i)，块序号按
	// 字节截断（第 256 块起回绕）。
	if expectedBlockByte(0) != 0 || expectedBlockByte(7) != 7 {
		t.Fatalf("expectedBlockByte 首块末块取值不符")
	}
	if expectedBlockByte(255) != 255 {
		t.Fatalf("expectedBlockByte(255) = %d, want 255", expectedBlockByte(255))
	}
	if expectedBlockByte(256) != 0 {
		t.Fatalf("expectedBlockByte(256) = %d, want 0（字节截断回绕）", expectedBlockByte(256))
	}
}

func TestCompareBlockDataMatchReturnsNil(t *testing.T) {
	got := bytes.Repeat([]byte{3}, 8)
	if diff := compareBlockData(3, 8, got); diff != nil {
		t.Fatalf("compareBlockData() = %+v, want nil（一致）", diff)
	}
}

func TestCompareBlockDataReportsFirstDiffOffset(t *testing.T) {
	// 多处差异取首个：期望第 3 块全 3，偏移 0 即差异，后续差异不覆盖。
	got := bytes.Repeat([]byte{9}, 8)
	diff := compareBlockData(3, 8, got)
	if diff == nil {
		t.Fatalf("compareBlockData() = nil, want 差异")
	}
	if diff.Offset != 0 || diff.WantByte != 3 || diff.GotByte != 9 {
		t.Fatalf("diff = %+v, want 偏移 0 期望 3 读回 9", diff)
	}
	// 差异在中段：首个差异偏移即首个不等字节处。
	mid := bytes.Repeat([]byte{3}, 8)
	mid[5] = 9
	mid[6] = 1
	diff = compareBlockData(3, 8, mid)
	if diff == nil || diff.Offset != 5 || diff.WantByte != 3 || diff.GotByte != 9 {
		t.Fatalf("diff = %+v, want 首个差异偏移 5 期望 3 读回 9", diff)
	}
}

func TestCompareBlockDataShortReadMarksMissingByteNegativeOne(t *testing.T) {
	// 读回短于块长：等值段比对完记长度差异，偏移取读回长度，缺失一侧记 -1。
	got := bytes.Repeat([]byte{3}, 5)
	diff := compareBlockData(3, 8, got)
	if diff == nil {
		t.Fatalf("compareBlockData() = nil, want 长度差异")
	}
	if diff.Offset != 5 || diff.WantByte != 3 || diff.GotByte != -1 {
		t.Fatalf("diff = %+v, want 偏移 5 期望 3 读回 -1", diff)
	}
	// 读回为空块：偏移 0 即长度差异。
	diff = compareBlockData(3, 8, nil)
	if diff == nil || diff.Offset != 0 || diff.WantByte != 3 || diff.GotByte != -1 {
		t.Fatalf("diff = %+v, want 偏移 0 期望 3 读回 -1", diff)
	}
}

func TestCompareBlockDataLongReadMarksWantByteNegativeOne(t *testing.T) {
	// 读回长于块长：等值段比对完记长度差异，期望一侧记 -1。
	got := append(bytes.Repeat([]byte{3}, 8), 9)
	diff := compareBlockData(3, 8, got)
	if diff == nil {
		t.Fatalf("compareBlockData() = nil, want 长度差异")
	}
	if diff.Offset != 8 || diff.WantByte != -1 || diff.GotByte != 9 {
		t.Fatalf("diff = %+v, want 偏移 8 期望 -1 读回 9", diff)
	}
}

func TestSampleIndicesAllBlocksWhenSampleZeroOrBeyond(t *testing.T) {
	identity := func(items []int) {}
	for _, sample := range []int{0, 8, 100} {
		got := sampleIndices(8, sample, identity)
		want := []int{0, 1, 2, 3, 4, 5, 6, 7}
		if len(got) != len(want) {
			t.Fatalf("sampleIndices(8, %d) = %v, want %v", sample, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("sampleIndices(8, %d) = %v, want %v", sample, got, want)
			}
		}
	}
}

func TestSampleIndicesPicksFirstLastAndShuffledMiddle(t *testing.T) {
	// shuffle 恒等：中间序号保持升序，取 [1..sample-2]；首 0 末 7 固定。
	got := sampleIndices(8, 3, func(items []int) {})
	if len(got) != 3 || got[0] != 0 || got[1] != 1 || got[2] != 7 {
		t.Fatalf("sampleIndices(8, 3) 恒等 shuffle = %v, want [0 1 7]", got)
	}
	// shuffle 反转：中间序号打乱后取前 sample-2 个，结果按序号升序。
	got = sampleIndices(8, 3, func(items []int) {
		for i, j := 0, len(items)-1; i < j; i, j = i+1, j-1 {
			items[i], items[j] = items[j], items[i]
		}
	})
	if len(got) != 3 || got[0] != 0 || got[1] != 6 || got[2] != 7 {
		t.Fatalf("sampleIndices(8, 3) 反转 shuffle = %v, want [0 6 7]", got)
	}
	// sample 小于 2 时中间取 0 个、首末照取。
	got = sampleIndices(2, 1, func(items []int) {})
	if len(got) != 2 || got[0] != 0 || got[1] != 1 {
		t.Fatalf("sampleIndices(2, 1) = %v, want [0 1]", got)
	}
}

// stubBlockClient 探针读回的存储客户端替身：只重写 GetBlock，其余方法不调用。
type stubBlockClient struct {
	sapi.BlockStoreClient
	resp *sapi.GetBlockResponse
	err  error
}

func (s *stubBlockClient) GetBlock(
	_ context.Context, _ *sapi.GetBlockRequest, _ ...grpc.CallOption,
) (*sapi.GetBlockResponse, error) {
	return s.resp, s.err
}

// testKeys 按 drill 块标识生成三段键链（D312）：布局取 16 位固定值，分片取 (0,0,0)。
func testKeys(t *testing.T, ids []string) []*sapi.BlockKey {
	t.Helper()
	layout := "0123456789abcdef"
	zero := 0
	keys, err := (&keyFlags{layoutID: &layout, pp: &zero, dcp: &zero, tp: &zero}).blockKeys(ids)
	if err != nil {
		t.Fatalf("构造三段键: %v", err)
	}
	return keys
}

func TestVerifyOneBlockConsistent(t *testing.T) {
	spec := &sapi.KVSpec{BlockBytes: 8}
	// 哈希清单按 seed 写块顺序排列，index 3 取第 4 个哈希（期望整块字节 3）。
	hashes := []string{"drill-h0", "drill-h1", "drill-h2", "drill-h3"}
	client := &stubBlockClient{resp: &sapi.GetBlockResponse{BlockData: bytes.Repeat([]byte{3}, 8)}}
	result := verifyOneBlock(client, spec, hashes, testKeys(t, hashes), 3)
	if !result.OK {
		t.Fatalf("result = %+v, want ok", result)
	}
	if result.Hash != "drill-h3" || result.Index != 3 {
		t.Fatalf("result = %+v, want hash drill-h3 index 3", result)
	}
	if result.Detail != "" {
		t.Fatalf("result.Detail = %q, want 空", result.Detail)
	}
}

func TestVerifyOneBlockReportsFirstDiff(t *testing.T) {
	spec := &sapi.KVSpec{BlockBytes: 8}
	hashes := []string{"drill-h0", "drill-h1", "drill-h2", "drill-h3"}
	got := bytes.Repeat([]byte{3}, 8)
	got[5] = 9
	client := &stubBlockClient{resp: &sapi.GetBlockResponse{BlockData: got}}
	result := verifyOneBlock(client, spec, hashes, testKeys(t, hashes), 3)
	if result.OK {
		t.Fatalf("result = %+v, want 不一致", result)
	}
	if result.DiffOffset != 5 || result.WantByte != 3 || result.GotByte != 9 {
		t.Fatalf("result = %+v, want 偏移 5 期望 3 读回 9", result)
	}
	if !strings.Contains(result.Detail, "首个差异偏移 5") {
		t.Fatalf("result.Detail = %q, want 含首个差异偏移", result.Detail)
	}
}

func TestBearerUnaryInterceptorAddsMetadata(t *testing.T) {
	var got string
	invoker := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		if md, ok := metadata.FromOutgoingContext(ctx); ok {
			if values := md.Get("authorization"); len(values) > 0 {
				got = values[0]
			}
		}
		return nil
	}
	if err := bearerUnaryInterceptor("drill-secret")(
		context.Background(), "/x", nil, nil, nil, invoker,
	); err != nil {
		t.Fatalf("interceptor: %v", err)
	}
	if got != "Bearer drill-secret" {
		t.Fatalf("authorization = %q, want Bearer drill-secret", got)
	}
}

func TestVerifyOneBlockReadFailureFails(t *testing.T) {
	spec := &sapi.KVSpec{BlockBytes: 8}
	client := &stubBlockClient{err: errors.New("boom")}
	result := verifyOneBlock(client, spec, []string{"drill-h0"}, testKeys(t, []string{"drill-h0"}), 0)
	if result.OK {
		t.Fatalf("result = %+v, want 读回失败判不一致", result)
	}
	if !strings.Contains(result.Detail, "读回失败") || !strings.Contains(result.Detail, "boom") {
		t.Fatalf("result.Detail = %q, want 含读回失败与错误原文", result.Detail)
	}
}
