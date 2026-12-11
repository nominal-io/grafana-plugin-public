package plugin

import (
	"context"
	"errors"
	"net"
	"net/url"

	"github.com/palantir/pkg/bearertoken"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// grpcWindowSize is where grpc-go's flow-control tuning stops. Starting there instead of at 64 KiB
// keeps the first large SQL result on a new connection from waiting on window updates.
const grpcWindowSize = 16 << 20

// dialNominalGRPC connects to the Nominal gRPC services on the host of the API base URL. gRPC
// dials a host rather than a URL and defaults to port 443.
func dialNominalGRPC(baseURL, userAgent string) (*grpc.ClientConn, error) {
	target, creds, err := grpcTarget(baseURL)
	if err != nil {
		return nil, err
	}
	return grpc.NewClient(target,
		// creds is plaintext only for an http base URL with a loopback IP address (see grpcTarget), so the
		// traffic stays on this machine. The HTTP client already sends the same API key to that URL
		// over plain http, and every other http base URL is refused.
		// nosemgrep: go.grpc.tls.grpc-client-new-insecure-connection.grpc-client-new-insecure-connection
		grpc.WithTransportCredentials(creds),
		grpc.WithUserAgent(userAgent),
		grpc.WithInitialWindowSize(grpcWindowSize),
		grpc.WithInitialConnWindowSize(grpcWindowSize),
	)
}

// grpcTarget picks the host to dial and its transport security from the API base URL. Plaintext
// gRPC is only used for an http base URL whose host is a loopback IP address, such as Nominal
// Desktop on 127.0.0.1, so the API key never crosses the network unencrypted. Host names are
// refused rather than resolved, so DNS cannot decide whether a call is encrypted.
func grpcTarget(baseURL string) (string, credentials.TransportCredentials, error) {
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Host == "" {
		return "", nil, errNotGRPCBaseURL
	}
	switch {
	case parsed.Scheme == "https":
		return parsed.Host, credentials.NewTLS(nil), nil
	case parsed.Scheme == "http" && isLoopbackIP(parsed.Hostname()):
		target := parsed.Host
		if parsed.Port() == "" {
			target = net.JoinHostPort(parsed.Hostname(), "80")
		}
		return target, insecure.NewCredentials(), nil
	}
	return "", nil, errNotGRPCBaseURL
}

func isLoopbackIP(host string) bool {
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

var errNotGRPCBaseURL = errors.New("the Nominal API base URL is not an https URL, or an http URL with a loopback IP address")

// withBearerToken attaches the API key to a gRPC call.
func withBearerToken(ctx context.Context, token bearertoken.Token) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+string(token))
}
