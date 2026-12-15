package server

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestTokenVerifier(t *testing.T) {
	verifier := NewTokenVerifier([]string{"token-a", "token-b"})
	if !verifier.Verify("token-a") {
		t.Fatal("Verify(token-a) = false, want true")
	}
	if verifier.Verify("unknown") {
		t.Error("Verify(unknown) = true, want false")
	}
	if verifier.Verify("") {
		t.Error("Verify(empty) = true, want false")
	}
}

func TestUnaryAuthInterceptor(t *testing.T) {
	verifier := NewTokenVerifier([]string{"token-a"})
	interceptor := UnaryAuthInterceptor(true, verifier)

	handler := func(ctx context.Context, req any) (any, error) {
		return "ok", nil
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer token-a"))
	got, err := interceptor(ctx, nil, &grpc.UnaryServerInfo{}, handler)
	if err != nil {
		t.Fatalf("interceptor: %v", err)
	}
	if got != "ok" {
		t.Errorf("handler result = %v, want ok", got)
	}

	if _, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{}, handler); status.Code(err) != codes.Unauthenticated {
		t.Errorf("missing token error = %v, want Unauthenticated", err)
	}
	badCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer bad"))
	if _, err := interceptor(badCtx, nil, &grpc.UnaryServerInfo{}, handler); status.Code(err) != codes.Unauthenticated {
		t.Errorf("bad token error = %v, want Unauthenticated", err)
	}
}

func TestUnaryAuthInterceptorDisabled(t *testing.T) {
	interceptor := UnaryAuthInterceptor(false, NewTokenVerifier([]string{"token-a"}))
	handler := func(ctx context.Context, req any) (any, error) {
		return "ok", nil
	}
	got, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{}, handler)
	if err != nil {
		t.Fatalf("interceptor: %v", err)
	}
	if got != "ok" {
		t.Errorf("handler result = %v, want ok", got)
	}
}

// testServerStream 是流式拦截器测试用的最小 grpc.ServerStream。
type testServerStream struct {
	ctx context.Context
}

func (s *testServerStream) SetHeader(metadata.MD) error  { return nil }
func (s *testServerStream) SendHeader(metadata.MD) error { return nil }
func (s *testServerStream) SetTrailer(metadata.MD)       {}
func (s *testServerStream) Context() context.Context     { return s.ctx }
func (s *testServerStream) SendMsg(any) error            { return nil }
func (s *testServerStream) RecvMsg(any) error            { return nil }

// TestStreamAuthInterceptor 覆盖流式 RPC 鉴权（D316）：缺 token 与错 token 回
// Unauthenticated，正确 Bearer 放行，health Watch 无 token 放行。
func TestStreamAuthInterceptor(t *testing.T) {
	verifier := NewTokenVerifier([]string{"token-a"})
	interceptor := StreamAuthInterceptor(true, verifier)
	called := false
	handler := func(any, grpc.ServerStream) error {
		called = true
		return nil
	}
	info := &grpc.StreamServerInfo{FullMethod: "/storage.api.StorageReporter/StreamEvents"}

	if err := interceptor(nil, &testServerStream{ctx: context.Background()}, info, handler); status.Code(err) != codes.Unauthenticated {
		t.Errorf("missing token error = %v, want Unauthenticated", err)
	}
	badCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer bad"))
	if err := interceptor(nil, &testServerStream{ctx: badCtx}, info, handler); status.Code(err) != codes.Unauthenticated {
		t.Errorf("bad token error = %v, want Unauthenticated", err)
	}
	goodCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer token-a"))
	if err := interceptor(nil, &testServerStream{ctx: goodCtx}, info, handler); err != nil {
		t.Fatalf("good token error = %v, want nil", err)
	}
	if !called {
		t.Fatal("handler not called with good token")
	}

	called = false
	health := &grpc.StreamServerInfo{FullMethod: healthWatchMethod}
	if err := interceptor(nil, &testServerStream{ctx: context.Background()}, health, handler); err != nil {
		t.Fatalf("health watch error = %v, want nil", err)
	}
	if !called {
		t.Fatal("handler not called for health watch")
	}
}

// TestStreamAuthInterceptorDisabled 覆盖关闭鉴权时流式 RPC 直接放行（D316）。
func TestStreamAuthInterceptorDisabled(t *testing.T) {
	interceptor := StreamAuthInterceptor(false, NewTokenVerifier([]string{"token-a"}))
	called := false
	err := interceptor(nil, &testServerStream{ctx: context.Background()}, &grpc.StreamServerInfo{
		FullMethod: "/storage.api.StorageReporter/StreamEvents",
	}, func(any, grpc.ServerStream) error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatalf("interceptor: %v", err)
	}
	if !called {
		t.Fatal("handler not called when auth disabled")
	}
}

func TestParseBearerToken(t *testing.T) {
	if got := ParseBearerToken("Bearer secret"); got != "secret" {
		t.Errorf("ParseBearerToken = %q, want secret", got)
	}
	if got := ParseBearerToken("Basic secret"); got != "" {
		t.Errorf("ParseBearerToken(non-bearer) = %q, want empty", got)
	}
}

func TestMTLSHandshake(t *testing.T) {
	caPEM, serverCertPEM, serverKeyPEM, clientCertPEM, clientKeyPEM := generateTLSMaterial(t)
	dir := t.TempDir()
	caFile := writePEM(t, dir, "ca.crt", caPEM)
	serverCertFile := writePEM(t, dir, "server.crt", serverCertPEM)
	serverKeyFile := writePEM(t, dir, "server.key", serverKeyPEM)
	clientCertFile := writePEM(t, dir, "client.crt", clientCertPEM)
	clientKeyFile := writePEM(t, dir, "client.key", clientKeyPEM)

	serverCfg, err := ServerTLSConfig(serverCertFile, serverKeyFile, caFile)
	if err != nil {
		t.Fatalf("server tls config: %v", err)
	}
	clientCfg, err := ClientTLSConfig(clientCertFile, clientKeyFile, caFile)
	if err != nil {
		t.Fatalf("client tls config: %v", err)
	}
	clientCfg.ServerName = "localhost"

	if err := handshake(serverCfg, clientCfg); err != nil {
		t.Fatalf("handshake with client certificate: %v", err)
	}

	noCert := clientCfg.Clone()
	noCert.Certificates = nil
	if err := handshake(serverCfg, noCert); err == nil {
		t.Fatal("handshake without client certificate succeeded, want failure")
	}
}

// TestTLSConfigRequiresMatchingEKU 覆盖证书用途校验（D283）：服务端证书不能
// 直接当客户端证书用、客户端证书不能当服务端证书用，装配期按 EKU 名报错。
func TestTLSConfigRequiresMatchingEKU(t *testing.T) {
	caPEM, serverCertPEM, serverKeyPEM, clientCertPEM, clientKeyPEM := generateTLSMaterial(t)
	dir := t.TempDir()
	caFile := writePEM(t, dir, "ca.crt", caPEM)
	serverCertFile := writePEM(t, dir, "server.crt", serverCertPEM)
	serverKeyFile := writePEM(t, dir, "server.key", serverKeyPEM)
	clientCertFile := writePEM(t, dir, "client.crt", clientCertPEM)
	clientKeyFile := writePEM(t, dir, "client.key", clientKeyPEM)

	if _, err := ClientTLSConfig(serverCertFile, serverKeyFile, caFile); err == nil || !strings.Contains(err.Error(), "ClientAuth") {
		t.Errorf("server cert as client: err = %v, want ClientAuth error", err)
	}
	if _, err := ServerTLSConfig(clientCertFile, clientKeyFile, caFile); err == nil || !strings.Contains(err.Error(), "ServerAuth") {
		t.Errorf("client cert as server: err = %v, want ServerAuth error", err)
	}
}

func TestServerTLSOptionPlaintext(t *testing.T) {
	option, err := ServerTLSOption("", "", "")
	if err != nil || option == nil {
		t.Fatalf("plaintext option = %v, %v; want non-nil, nil", option, err)
	}
	cfg, err := ServerTLSConfig("", "", "")
	if err != nil || cfg != nil {
		t.Fatalf("plaintext tls config = %v, %v; want nil, nil", cfg, err)
	}
}

func handshake(serverCfg, clientCfg *tls.Config) error {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()

	serverErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer conn.Close()
		tlsConn := tls.Server(conn, serverCfg)
		serverErr <- tlsConn.Handshake()
	}()

	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		return err
	}
	defer conn.Close()
	tlsConn := tls.Client(conn, clientCfg)
	clientErr := tlsConn.Handshake()
	if clientErr != nil {
		return clientErr
	}
	return <-serverErr
}

func generateTLSMaterial(t *testing.T) (caPEM, serverCertPEM, serverKeyPEM, clientCertPEM, clientKeyPEM []byte) {
	t.Helper()
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate ca key: %v", err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "kvferry-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create ca: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse ca: %v", err)
	}
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	serverCertPEM, serverKeyPEM = signLeaf(t, caCert, caKey, 2, "kvferry-test-server", []string{"localhost"}, []net.IP{net.ParseIP("127.0.0.1")}, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	clientCertPEM, clientKeyPEM = signLeaf(t, caCert, caKey, 3, "kvferry-test-client", nil, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	return caPEM, serverCertPEM, serverKeyPEM, clientCertPEM, clientKeyPEM
}

func signLeaf(t *testing.T, caCert *x509.Certificate, caKey *rsa.PrivateKey, serial int64, commonName string, dns []string, ips []net.IP, usages []x509.ExtKeyUsage) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  usages,
		DNSNames:     dns,
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	return certPEM, keyPEM
}

func writePEM(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return path
}
