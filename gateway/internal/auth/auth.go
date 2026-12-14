package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
)

// LoadTokenFile 读取 Secret 挂载的 token 文件并去掉首尾空白。文件缺失、不可读
// 或内容为空都视为配置错误（D314）。
func LoadTokenFile(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read token file: %w", err)
	}
	token := strings.TrimSpace(string(raw))
	if token == "" {
		return "", fmt.Errorf("token file is empty: %s", path)
	}
	return token, nil
}

// Bearer 校验入口请求的 Authorization: Bearer <token>。校验失败写 401 并记
// 拒绝原因与 token 摘要前缀，不输出 token 原文（D314）。
func Bearer(token string, next http.Handler) http.Handler {
	expected := sha256.Sum256([]byte(token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		presented, ok := parseBearer(r.Header.Get("Authorization"))
		reason := "missing_token"
		if ok {
			reason = "invalid_token"
		}
		got := sha256.Sum256([]byte(presented))
		if ok && subtle.ConstantTimeCompare(got[:], expected[:]) == 1 {
			next.ServeHTTP(w, r)
			return
		}
		digest := ""
		if ok {
			digest = digestPrefix(got)
		}
		slog.Warn("gateway auth rejected",
			"component", "gateway",
			"request_id", r.Header.Get("X-Request-Id"),
			"reason", reason,
			"token_digest", digest,
		)
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	})
}

func parseBearer(header string) (string, bool) {
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return "", false
	}
	token := strings.TrimSpace(strings.TrimPrefix(header, prefix))
	if token == "" {
		return "", false
	}
	return token, true
}

func digestPrefix(sum [32]byte) string {
	return hex.EncodeToString(sum[:8])
}
