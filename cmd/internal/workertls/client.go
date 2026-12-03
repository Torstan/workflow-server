package workertls

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// Dial configures a worker connection with mutual TLS, or plaintext on loopback.
func (f Files) Dial(address string) (*grpc.ClientConn, error) {
	cert, ca, err := f.Load()
	if err != nil {
		return nil, fmt.Errorf("worker TLS configuration: %w", err)
	}
	transport := insecure.NewCredentials()
	if cert != nil {
		transport = credentials.NewTLS(&tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{*cert},
			RootCAs:      ca,
		})
	} else {
		addr, err := net.ResolveTCPAddr("tcp", address)
		if err != nil {
			return nil, fmt.Errorf("resolve Scheduler address: %w", err)
		}
		if !addr.IP.IsLoopback() {
			return nil, errors.New("non-loopback Scheduler requires mutual TLS (-tls-cert, -tls-key, -tls-ca)")
		}
		// Dial the same resolved address that passed the loopback check.
		address = addr.String()
	}
	return grpc.NewClient(address, grpc.WithTransportCredentials(transport))
}
