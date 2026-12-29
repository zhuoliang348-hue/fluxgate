package control

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"strings"

	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/observability"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type ClientOptions = config.ControlConfig
type ServerOptions struct {
	AuthToken                          string
	TLSEnabled                         bool
	TLSCertFile, TLSKeyFile, TLSCAFile string
	Tracing                            *observability.Tracing
}

func transportCredentials(o config.ControlConfig, server bool) (credentials.TransportCredentials, error) {
	if err := o.ValidateSecurity(); err != nil {
		return nil, err
	}
	if !o.TLSEnabled {
		return insecure.NewCredentials(), nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: o.TLSServerName}
	if server && o.TLSCertFile == "" {
		return nil, errors.New("control TLS server requires certificate and key")
	}
	if o.TLSCertFile != "" {
		cert, err := tls.LoadX509KeyPair(o.TLSCertFile, o.TLSKeyFile)
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	if o.TLSCAFile != "" {
		data, err := os.ReadFile(o.TLSCAFile)
		if err != nil {
			return nil, err
		}
		ca := x509.NewCertPool()
		if !ca.AppendCertsFromPEM(data) {
			return nil, errors.New("invalid control TLS CA")
		}
		if server {
			cfg.ClientCAs = ca
			cfg.ClientAuth = tls.RequireAndVerifyClientCert
		} else {
			cfg.RootCAs = ca
		}
	}
	return credentials.NewTLS(cfg), nil
}

func authenticate(token string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if token != "" && !strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			v := metadata.ValueFromIncomingContext(ctx, "authorization")
			if len(v) != 1 || subtle.ConstantTimeCompare([]byte(v[0]), []byte("Bearer "+token)) != 1 {
				return nil, status.Error(codes.Unauthenticated, "invalid control credentials")
			}
		}
		return next(ctx, req)
	}
}
