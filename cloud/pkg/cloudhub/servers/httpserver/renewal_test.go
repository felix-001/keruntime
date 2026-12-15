package httpserver

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/emicklei/go-restful"
	"github.com/golang-jwt/jwt"

	hubconfig "github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/config"
	"github.com/kubeedge/kubeedge/common/certrotation"
	"github.com/kubeedge/kubeedge/common/constants"
	"github.com/kubeedge/kubeedge/edge/pkg/edgehub/certificate"
	"github.com/kubeedge/kubeedge/pkg/apis/componentconfig/edgecore/v1alpha2"
)

func TestEdgeCertificateRenewal(t *testing.T) {
	previous := hubconfig.Config
	t.Cleanup(func() { hubconfig.Config = previous })
	caDER, key, err := NewCertificateAuthorityDer()
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caKey, err := x509.MarshalECPrivateKey(key.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	hubconfig.Config.Ca, hubconfig.Config.CaKey = caDER, caKey
	hubconfig.Config.EdgeCertSigningDuration = 7
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	now := time.Now()
	manager := certificate.NewCertManager(v1alpha2.EdgeHub{}, "test-node")
	makeLeaf := func(name pkix.Name, usage x509.ExtKeyUsage, until time.Time) tls.Certificate {
		t.Helper()
		priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{SerialNumber: big.NewInt(now.UnixNano()), Subject: name, NotBefore: now.Add(-time.Hour),
			NotAfter: until, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage},
			IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, priv.Public(), key)
		if err != nil {
			t.Fatal(err)
		}
		leaf, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: leaf}
	}
	valid := makeLeaf(manager.CR.Subject, x509.ExtKeyUsageClientAuth, now.Add(time.Hour))
	expired := makeLeaf(manager.CR.Subject, x509.ExtKeyUsageClientAuth, now.Add(-time.Minute))
	wrong := makeLeaf(pkix.Name{CommonName: "different"}, x509.ExtKeyUsageClientAuth, now.Add(time.Hour))
	serverCert := makeLeaf(pkix.Name{CommonName: "test-server"}, x509.ExtKeyUsageServerAuth, now.Add(time.Hour))
	createServer := func(clientAuth tls.ClientAuthType) *httptest.Server {
		container := restful.NewContainer()
		ws := new(restful.WebService)
		ws.Path("/")
		ws.Route(ws.GET(constants.DefaultCertURL).To(edgeCoreClientCert))
		container.Add(ws)
		s := httptest.NewUnstartedServer(container)
		s.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert}, ClientAuth: clientAuth}
		s.StartTLS()
		t.Cleanup(s.Close)
		return s
	}
	direct := createServer(tls.RequestClientCert)
	terminated := createServer(tls.NoClientCert)
	for _, srv := range []*httptest.Server{direct, terminated} {
		pk, der, err := manager.GetEdgeCert(srv.URL+constants.DefaultCertURL, caPEM, valid, "")
		if err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil || !pk.PublicKey.Equal(cert.PublicKey) || pk.PublicKey.Equal(valid.Leaf.PublicKey) {
			t.Fatal("rotation did not issue the requested new key")
		}
	}
	bootstrap := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.StandardClaims{ExpiresAt: now.Add(time.Minute).Unix()})
	token, err := bootstrap.SignedString(caKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = manager.GetEdgeCert(direct.URL+constants.DefaultCertURL, caPEM, tls.Certificate{}, token); err != nil {
		t.Fatal(err)
	}

	t.Run("pinned renewal and token enrollment", func(t *testing.T) {
		pin := fmt.Sprintf("%x", sha256.Sum256(valid.Leaf.RawSubjectPublicKeyInfo))
		previousPins := hubconfig.Config.DomainCertificateSyncNodeKeyPins
		hubconfig.Config.DomainCertificateSyncNodeKeyPins = map[string][]string{manager.NodeName: {pin}}
		t.Cleanup(func() { hubconfig.Config.DomainCertificateSyncNodeKeyPins = previousPins })
		// CSR and new client leaf must both use the provisioned key.
		for _, srv := range []*httptest.Server{direct, terminated} {
			newKey, der, err := manager.GetEdgeCert(srv.URL+constants.DefaultCertURL, caPEM, valid, "")
			if err != nil {
				t.Fatal(err)
			}
			leaf, err := x509.ParseCertificate(der)
			if err != nil || newKey != nil || !bytes.Equal(leaf.RawSubjectPublicKeyInfo, valid.Leaf.RawSubjectPublicKeyInfo) || leaf.Equal(valid.Leaf) {
				t.Fatal("pinned renewal changed the key or failed to issue a new leaf")
			}
		}
		other := makeLeaf(manager.CR.Subject, x509.ExtKeyUsageClientAuth, now.Add(time.Hour))
		if _, _, err := manager.GetEdgeCert(terminated.URL+constants.DefaultCertURL, caPEM, other, ""); err == nil {
			t.Fatal("non-pinned renewal credential accepted")
		}
		keyPath := filepath.Join(t.TempDir(), "node.key")
		pinnedManager := certificate.NewCertManager(v1alpha2.EdgeHub{TLSPrivateKeyFile: keyPath}, manager.NodeName)
		for _, pair := range []tls.Certificate{other, valid} {
			keyDER, err := x509.MarshalECPrivateKey(pair.PrivateKey.(*ecdsa.PrivateKey))
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0600); err != nil {
				t.Fatal(err)
			}
			newKey, der, err := pinnedManager.GetEdgeCert(terminated.URL+constants.DefaultCertURL, caPEM, tls.Certificate{}, token)
			if pair.Leaf == other.Leaf {
				if err == nil {
					t.Fatal("valid token issued a certificate for an unauthorized key")
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			leaf, err := x509.ParseCertificate(der)
			if err != nil || newKey != nil || !bytes.Equal(leaf.RawSubjectPublicKeyInfo, valid.Leaf.RawSubjectPublicKeyInfo) {
				t.Fatal("authorized token recovery did not use the provisioned key")
			}
		}
	})

	makeCSR := func(sub pkix.Name) []byte {
		priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: sub}, priv)
		if err != nil {
			t.Fatal(err)
		}
		return der
	}
	csr := makeCSR(manager.CR.Subject)
	proof := func(cert tls.Certificate, data []byte, at time.Time) string {
		v, err := certrotation.Sign(cert, manager.NodeName, data, at)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	signed := proof(valid, csr, now)
	other := makeCSR(pkix.Name{CommonName: "different"})
	for _, tc := range []struct {
		name        string
		peer        *tls.Certificate
		proof       string
		csr         []byte
		node, usage string
		want        int
	}{
		{"legacy TLS client", &valid, "", csr, manager.NodeName, "", 200},
		{"unproven rotation", nil, "", csr, manager.NodeName, "", 401},
		{"expired TLS certificate", &expired, "", csr, manager.NodeName, "", 401},
		{"expired proof certificate", nil, proof(expired, csr, now), csr, manager.NodeName, "", 401},
		{"mismatched TLS and proof", &wrong, signed, csr, manager.NodeName, "", 401},
		{"substituted node name", nil, signed, csr, "different", "", 401},
		{"substituted CSR", nil, signed, makeCSR(manager.CR.Subject), manager.NodeName, "", 401},
		{"stale proof", nil, proof(valid, csr, now.Add(-10*time.Minute)), csr, manager.NodeName, "", 401},
		{"different identity", nil, proof(valid, other, now), other, manager.NodeName, "", 403},
		{"different usage", nil, signed, csr, manager.NodeName, "[1]", 403},
		{"server certificate", nil, proof(serverCert, csr, now), csr, manager.NodeName, "", 401},
		{"invalid proof", nil, "malformed", csr, manager.NodeName, "", 401},
		{"malformed CSR", &valid, "", []byte("broken"), manager.NodeName, "", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, direct.URL+constants.DefaultCertURL, bytes.NewReader(tc.csr))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set(constants.NodeName, tc.node)
			if tc.proof != "" {
				req.Header.Set(certrotation.Header, tc.proof)
			}
			if tc.usage != "" {
				req.Header.Set("ExtKeyUsages", tc.usage)
			}
			roots := x509.NewCertPool()
			roots.AddCert(ca)
			cfg := &tls.Config{RootCAs: roots}
			if tc.peer != nil {
				cfg.Certificates = []tls.Certificate{*tc.peer}
			}
			cl := &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}, Timeout: 3 * time.Second}
			defer cl.CloseIdleConnections()
			res, err := cl.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if res.StatusCode != tc.want {
				t.Fatalf("status %d, want %d", res.StatusCode, tc.want)
			}
		})
	}
}

func TestEdgeCertificateToleratesSlowEdgeClock(t *testing.T) {
	previous := hubconfig.Config
	t.Cleanup(func() { hubconfig.Config = previous })
	caKey, err := NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test issuer"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(30 * 24 * time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, caKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	hubconfig.Config.Ca = der
	hubconfig.Config.CaKey, err = x509.MarshalECPrivateKey(caKey.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	hubconfig.Config.EdgeCertSigningDuration = 7
	client, err := NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	der, err = signCerts(pkix.Name{CommonName: "kubeedge.io", Organization: []string{"kubeEdge"}}, client.Public(), []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	opts := x509.VerifyOptions{Roots: roots, CurrentTime: now.Add(-30 * time.Second), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	if _, err := leaf.Verify(opts); err != nil {
		t.Fatalf("client clock 30s behind issuer: %v", err)
	}
	if leaf.NotBefore.Before(now.Add(-2*time.Minute)) || leaf.NotAfter.Before(now.Add(7*24*time.Hour)) || leaf.NotAfter.After(time.Now().Add(7*24*time.Hour)) {
		t.Fatalf("unexpected certificate validity %v through %v", leaf.NotBefore, leaf.NotAfter)
	}
	opts.CurrentTime = now.Add(-3 * time.Minute)
	if _, err := leaf.Verify(opts); err == nil {
		t.Fatal("accepted certificate before the allowed skew window")
	}
	opts.CurrentTime = leaf.NotAfter.Add(time.Second)
	if _, err := leaf.Verify(opts); err == nil {
		t.Fatal("accepted expired certificate")
	}
}
