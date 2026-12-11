package plugin

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// newInMemoryConn serves the services register adds over an in-memory connection.
func newInMemoryConn(t *testing.T, register func(*grpc.Server)) *grpc.ClientConn {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	register(server)
	go func() { _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient() error = %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()
	})
	return conn
}

func TestGRPCTarget(t *testing.T) {
	for _, tc := range []struct {
		baseURL      string
		wantTarget   string
		wantSecurity string
	}{
		{"https://api.gov.nominal.io/api", "api.gov.nominal.io", "tls"},
		{"https://nominal.example.com:8443/api/", "nominal.example.com:8443", "tls"},
		{"http://127.0.0.1:4318/api", "127.0.0.1:4318", "insecure"},
		{"http://127.1.2.3:4318/api", "127.1.2.3:4318", "insecure"},
		{"http://127.0.0.1/api", "127.0.0.1:80", "insecure"},
		{"http://[::1]:4318/api", "[::1]:4318", "insecure"},
	} {
		target, creds, err := grpcTarget(tc.baseURL)
		if err != nil {
			t.Fatalf("grpcTarget(%q) error = %v", tc.baseURL, err)
		}
		if target != tc.wantTarget || creds.Info().SecurityProtocol != tc.wantSecurity {
			t.Errorf("grpcTarget(%q) = %q, %q, want %q, %q", tc.baseURL, target, creds.Info().SecurityProtocol, tc.wantTarget, tc.wantSecurity)
		}
	}
	for _, baseURL := range []string{"", "api.gov.nominal.io", "ftp://admin:secret@nominal.internal/api", "https://%zz", "http:///api",
		"http://admin:secret@nominal.internal/api", "http://10.0.0.5:8080/api", "http://localhost.example.com/api", "http://localhost:4318/api", "http://LocalHost/api", "http://[::ffff:10.0.0.5]/api"} {
		if _, _, err := grpcTarget(baseURL); err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("grpcTarget(%q) error = %v, want an error that does not repeat the URL", baseURL, err)
		}
	}
}

// TestDialNominalGRPCOverHTTP calls a plaintext gRPC server on a real port, the way an http base
// URL is served, and checks that the call names the base URL's host.
func TestDialNominalGRPCOverHTTP(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	var authority string
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		authority = strings.Join(md.Get(":authority"), ",")
		return handler(ctx, req)
	}))
	healthpb.RegisterHealthServer(server, health.NewServer())
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	conn, err := dialNominalGRPC("http://"+listener.Addr().String()+"/api", "test")
	if err != nil {
		t.Fatalf("dialNominalGRPC() error = %v", err)
	}
	defer func() { _ = conn.Close() }()
	resp, err := healthpb.NewHealthClient(conn).Check(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("Check() error = %v", err)
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("Check() status = %v, want SERVING", resp.GetStatus())
	}
	if authority != listener.Addr().String() {
		t.Errorf(":authority = %q, want %q", authority, listener.Addr().String())
	}
}

// TestDialNominalGRPCThroughHTTP1 checks that an http base URL behind a server that only speaks
// HTTP/1.1 fails as Unavailable, which the SQL and dataset routes report as a gateway error.
func TestDialNominalGRPCThroughHTTP1(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	conn, err := dialNominalGRPC(server.URL+"/api", "test")
	if err != nil {
		t.Fatalf("dialNominalGRPC() error = %v", err)
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if status.Code(err) != codes.Unavailable {
		t.Errorf("Check() error = %v, want Unavailable", err)
	}
}
