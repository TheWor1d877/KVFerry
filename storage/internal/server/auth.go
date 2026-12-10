package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"os"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// TokenVerifier 按 token 的 SHA-256 摘要比对静态白名单（D283）。
type TokenVerifier struct {
	hashes  [][32]byte
	tenants []string
}

// NewTokenVerifier 由 token 到租户的映射建立校验器。
func NewTokenVerifier(tokens map[string]string) *TokenVerifier {
	v := &TokenVerifier{hashes: make([][32]byte, 0, len(tokens)), tenants: make([]string, 0, len(tokens))}
	for token, tenant := range tokens {
		v.hashes = append(v.hashes, sha256.Sum256([]byte(token)))
		v.tenants = append(v.tenants, tenant)
	}
	return v
}

// Verify 返回 token 对应的租户；未命中返回 false。比对遍历全部条目并使用
// 常量时间比较，耗时与命中位置无关。
func (v *TokenVerifier) Verify(token string) (string, bool) {
	hash := sha256.Sum256([]byte(token))
	tenant := ""
	matched := 0
	for i, candidate := range v.hashes {
		if subtle.ConstantTimeCompare(hash[:], candidate[:]) == 1 {
			matched = 1
			tenant = v.tenants[i]
		}
	}
	return tenant, matched == 1
}

type tenantContextKey struct{}

// TenantFromContext 返回拦截器写入的租户；未认证时为空串。
func TenantFromContext(ctx context.Context) string {
	tenant, _ := ctx.Value(tenantContextKey{}).(string)
	return tenant
}

// ParseBearerToken 从 Authorization 头取 Bearer 之后的 token，格式不符返回空串。
func ParseBearerToken(header string) string {
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return ""
	}
	return strings.TrimSpace(strings.TrimPrefix(header, prefix))
}

// UnaryAuthInterceptor 在 required 为 true 时校验 Bearer token（D283），通过后把
// 租户写入 context；required 为 false 时放行且不写入租户。
func UnaryAuthInterceptor(required bool, verifier *TokenVerifier) grpc.UnaryServerInterceptor {
	return unaryAuthInterceptor(required, verifier, "", nil)
}

// UnaryAuthInterceptorWithLog 与 UnaryAuthInterceptor 行为一致，校验失败时打
// `auth rejected` 日志（D283）。日志不输出 token 原文。
func UnaryAuthInterceptorWithLog(required bool, verifier *TokenVerifier, nodeID string, log *telemetry.Logger) grpc.UnaryServerInterceptor {
	return unaryAuthInterceptor(required, verifier, nodeID, log)
}

func unaryAuthInterceptor(required bool, verifier *TokenVerifier, nodeID string, log *telemetry.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !required {
			return handler(ctx, req)
		}
		md, _ := metadata.FromIncomingContext(ctx)
		token := ""
		if values := md.Get("authorization"); len(values) > 0 {
			token = ParseBearerToken(values[0])
		}
		tenant, ok := verifier.Verify(token)
		if !ok {
			if log != nil {
				reason := "unknown_token"
				if token == "" {
					reason = "missing_token"
				}
				log.Warn("auth rejected", telemetry.Fields{
					NodeID: nodeID,
					Result: "unauthenticated",
					Reason: reason,
				})
			}
			return nil, status.Error(codes.Unauthenticated, "unauthenticated")
		}
		return handler(context.WithValue(ctx, tenantContextKey{}, tenant), req)
	}
}

// ServerTLSConfig 加载服务端证书、私钥与客户端 CA，返回要求并校验客户端证书的
// tls.Config（D283）。三项全空返回 nil 表示明文。
func ServerTLSConfig(certFile, keyFile, caFile string) (*tls.Config, error) {
	if certFile == "" && keyFile == "" && caFile == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load server tls key pair: %w", err)
	}
	if err := requireExtKeyUsage(cert, x509.ExtKeyUsageServerAuth, "server", certFile); err != nil {
		return nil, err
	}
	pool, err := loadCAPool(caFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS12,
	}, nil
}

// ServerTLSOption 把 ServerTLSConfig 转成 grpc.ServerOption；三项全空返回明文选项。
func ServerTLSOption(certFile, keyFile, caFile string) (grpc.ServerOption, error) {
	tlsConfig, err := ServerTLSConfig(certFile, keyFile, caFile)
	if err != nil {
		return nil, err
	}
	if tlsConfig == nil {
		return grpc.Creds(insecure.NewCredentials()), nil
	}
	return grpc.Creds(credentials.NewTLS(tlsConfig)), nil
}

// ClientTLSConfig 加载客户端证书、私钥与 CA，供远端 dial 与管理面客户端使用
// （D283）。三项全空返回 nil 表示明文。
func ClientTLSConfig(certFile, keyFile, caFile string) (*tls.Config, error) {
	if certFile == "" && keyFile == "" && caFile == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load client tls key pair: %w", err)
	}
	if err := requireExtKeyUsage(cert, x509.ExtKeyUsageClientAuth, "client", certFile); err != nil {
		return nil, err
	}
	pool, err := loadCAPool(caFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
		MinVersion:   tls.VersionTLS12,
	}, nil
}

// requireExtKeyUsage 校验证书声明的扩展用途（D283）：未限定用途的证书视为
// 任意用途可用，限定后必须含期望用途。服务端证书缺 ServerAuth 或客户端证书
// 缺 ClientAuth 时在装配期报错，避免握手期才暴露。
func requireExtKeyUsage(cert tls.Certificate, want x509.ExtKeyUsage, role, path string) error {
	if len(cert.Certificate) == 0 {
		return fmt.Errorf("%s certificate %s contains no leaf", role, path)
	}
	leaf := cert.Leaf
	if leaf == nil {
		parsed, err := x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			return fmt.Errorf("parse %s certificate %s: %w", role, path, err)
		}
		leaf = parsed
	}
	if len(leaf.ExtKeyUsage) == 0 {
		return nil
	}
	for _, usage := range leaf.ExtKeyUsage {
		if usage == want {
			return nil
		}
	}
	return fmt.Errorf("%s certificate %s lacks %s EKU", role, path, extKeyUsageName(want))
}

func extKeyUsageName(usage x509.ExtKeyUsage) string {
	switch usage {
	case x509.ExtKeyUsageServerAuth:
		return "ServerAuth"
	case x509.ExtKeyUsageClientAuth:
		return "ClientAuth"
	default:
		return fmt.Sprintf("ExtKeyUsage(%d)", int(usage))
	}
}

func loadCAPool(path string) (*x509.CertPool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read tls ca file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(raw) {
		return nil, fmt.Errorf("tls ca file contains no certificates: %s", path)
	}
	return pool, nil
}

// TokenHex 返回 token 的 SHA-256 十六进制摘要，供日志或诊断使用，不输出原文。
func TokenHex(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}
