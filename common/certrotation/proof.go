// Package certrotation binds a renewal CSR to the holder of an existing
// client certificate, including when HTTPS terminates before CloudCore.
package certrotation

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const (
	Header = "X-KubeEdge-Renewal"
	// PinnedKeyHeader asks an authenticated client to submit a new CSR
	// signed with its provisioned key. CloudCore rechecks the pin on retry.
	PinnedKeyHeader = "X-KubeEdge-Use-Pinned-Key"
	maxHeaderBytes  = 8192
	// MaxClockSkew is shared by request freshness and client leaf issuance.
	MaxClockSkew = 2 * time.Minute
)

type proof struct {
	Leaf      []byte
	IssuedAt  int64
	Signature []byte
}

// Each variable-length field is hashed before concatenation. A captured
// proof can authorize only this same key and CSR during the short window.
func (p proof) payload(node string, csr []byte) []byte {
	return []byte(fmt.Sprintf("kubeedge/edge.crt/renew/v1\n%d\n%x\n%x\n%x",
		p.IssuedAt, sha256.Sum256(p.Leaf), sha256.Sum256([]byte(node)), sha256.Sum256(csr)))
}

func Sign(cert tls.Certificate, node string, csr []byte, now time.Time) (string, error) {
	signer, ok := cert.PrivateKey.(crypto.Signer)
	if !ok || len(cert.Certificate) == 0 || node == "" || len(csr) == 0 {
		return "", errors.New("missing credentials, node or CSR for certificate renewal")
	}
	p := proof{Leaf: cert.Certificate[0], IssuedAt: now.Unix()}
	digest := sha256.Sum256(p.payload(node, csr))
	sig, err := signer.Sign(rand.Reader, digest[:], crypto.SHA256)
	if err != nil {
		return "", err
	}
	p.Signature = sig
	data, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	encoded := base64.RawURLEncoding.EncodeToString(data)
	if len(encoded) > maxHeaderBytes {
		return "", errors.New("certificate renewal proof is too large")
	}
	return encoded, nil
}

// Verify authenticates the request under the supplied leaf key. The caller
// must additionally verify the certificate chain, validity and client usage.
func Verify(encoded, node string, csr []byte, now time.Time) (*x509.Certificate, error) {
	if len(encoded) > maxHeaderBytes || node == "" || len(csr) == 0 {
		return nil, errors.New("invalid certificate renewal request")
	}
	data, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	var p proof
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, err
	}
	ts := time.Unix(p.IssuedAt, 0)
	if ts.Before(now.Add(-MaxClockSkew)) || ts.After(now.Add(MaxClockSkew)) {
		return nil, errors.New("certificate renewal proof outside time window")
	}
	leaf, err := x509.ParseCertificate(p.Leaf)
	if err != nil {
		return nil, err
	}
	var algorithm x509.SignatureAlgorithm
	switch leaf.PublicKey.(type) {
	case *ecdsa.PublicKey:
		algorithm = x509.ECDSAWithSHA256
	case *rsa.PublicKey:
		algorithm = x509.SHA256WithRSA
	default:
		return nil, errors.New("unsupported certificate renewal key type")
	}
	if err := leaf.CheckSignature(algorithm, p.payload(node, csr), p.Signature); err != nil {
		return nil, err
	}
	return leaf, nil
}
