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
	verifier := NewTokenVerifier(map[string]string{"token-a": "tenant-a", "token-b": "tenant-b"})
	if tenant, ok := verifier.Verify("token-a"); !ok || tenant != "tenant-a" {
		t.Fatalf("Verify(token-a) = %q, %v; want tenant-a, true", tenant, ok)
	}
	if _, ok := verifier.Verify("unknown"); ok {
		t.Error("Verify(unknown) = true, want false")
	}
	if _, ok := verifier.Verify(""); ok {
		t.Error("Verify(empty) = true, want false")
	}
}

func TestUnaryAuthInterceptor(t *testing.T) {
	verifier := NewTokenVerifier(map[string]string{"token-a": "tenant-a"})
	interceptor := UnaryAuthInterceptor(true, verifier)

	handler := func(ctx context.Context, req any) (any, error) {
		return TenantFromContext(ctx), nil
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer token-a"))
	got, err := interceptor(ctx, nil, &grpc.UnaryServerInfo{}, handler)
	if err != nil {
		t.Fatalf("interceptor: %v", err)
	}
	if got != "tenant-a" {
		t.Errorf("tenant = %v, want tenant-a", got)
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
	interceptor := UnaryAuthInterceptor(false, NewTokenVerifier(map[string]string{"token-a": "tenant-a"}))
	handler := func(ctx context.Context, req any) (any, error) {
		return TenantFromContext(ctx), nil
	}
	got, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{}, handler)
	if err != nil {
		t.Fatalf("interceptor: %v", err)
	}
	if got != "" {
		t.Errorf("tenant = %v, want empty", got)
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
