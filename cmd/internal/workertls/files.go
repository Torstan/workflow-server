package workertls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

type Files struct {
	Cert string
	Key  string
	CA   string
}

// Load returns no certificate or CA if all three paths are empty.
func (f Files) Load() (*tls.Certificate, *x509.CertPool, error) {
	if f == (Files{}) {
		return nil, nil, nil
	}
	if f.Cert == "" || f.Key == "" || f.CA == "" {
		return nil, nil, errors.New("certificate, key and CA files must be configured together")
	}
	cert, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, nil, fmt.Errorf("load TLS key pair: %w", err)
	}
	pem, err := os.ReadFile(f.CA)
	if err != nil {
		return nil, nil, fmt.Errorf("read TLS CA: %w", err)
	}
	ca := x509.NewCertPool()
	if !ca.AppendCertsFromPEM(pem) {
		return nil, nil, errors.New("TLS CA file contains no valid certificates")
	}
	return &cert, ca, nil
}
