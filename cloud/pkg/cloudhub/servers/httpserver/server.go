/*
Copyright 2020 The KubeEdge Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package httpserver

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/emicklei/go-restful"
	"github.com/golang-jwt/jwt"
	certutil "k8s.io/client-go/util/cert"
	"k8s.io/klog/v2"

	hubconfig "github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/config"
	"github.com/kubeedge/kubeedge/common/certrotation"
	"github.com/kubeedge/kubeedge/common/constants"
)

// StartHTTPServer starts the http service
func StartHTTPServer() {
	serverContainer := restful.NewContainer()
	ws := new(restful.WebService)
	ws.Path("/")
	ws.Route(ws.GET(constants.DefaultCertURL).To(edgeCoreClientCert))
	ws.Route(ws.GET(constants.DefaultCAURL).To(getCA))
	ws.Route(ws.POST(constants.DefaultNodeUpgradeURL).To(upgradeEdge))
	serverContainer.Add(ws)

	addr := fmt.Sprintf("%s:%d", hubconfig.Config.HTTPS.Address, hubconfig.Config.HTTPS.Port)

	cert, err := tls.X509KeyPair(pem.EncodeToMemory(&pem.Block{Type: certutil.CertificateBlockType, Bytes: hubconfig.Config.Cert}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: hubconfig.Config.Key}))

	if err != nil {
		klog.Exit(err)
	}

	server := &http.Server{
		Addr:    addr,
		Handler: serverContainer,
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{cert},
			ClientAuth:   tls.RequestClientCert,
		},
	}
	klog.Exit(server.ListenAndServeTLS("", ""))
}

// getCA returns the caCertDER
func getCA(request *restful.Request, response *restful.Response) {
	caCertDER := hubconfig.Config.Ca
	if _, err := response.Write(caCertDER); err != nil {
		klog.Errorf("failed to write caCertDER, err: %v", err)
	}
}

// EncodeCertPEM returns PEM-encoded certificate data
func EncodeCertPEM(cert *x509.Certificate) []byte {
	block := pem.Block{
		Type:  certutil.CertificateBlockType,
		Bytes: cert.Raw,
	}
	return pem.EncodeToMemory(&block)
}

// Request a client certificate on direct TLS connections. A TLS-terminating
// proxy can forward a proof signed by the current leaf over the exact CSR.
func edgeCoreClientCert(request *restful.Request, response *restful.Response) {
	r := request.Request
	var peer *x509.Certificate
	if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
		peer = r.TLS.PeerCertificates[0]
	}
	proofs := r.Header.Values(certrotation.Header)
	if peer == nil && len(proofs) == 0 && !verifyAuthorization(response, r) {
		klog.Warningf("Rejected edge enrollment for node %q: invalid token", r.Header.Get(constants.NodeName))
		return
	}
	r.Body = http.MaxBytesReader(response, r.Body, constants.MaxRespBodyLength)
	der, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(response, "cannot read certificate request", http.StatusBadRequest)
		return
	}
	if len(proofs) > 0 {
		leaf, err := certrotation.Verify(proofs[0], r.Header.Get(constants.NodeName), der, time.Now())
		if err != nil || len(proofs) != 1 || (peer != nil && !peer.Equal(leaf)) {
			http.Error(response, "invalid certificate renewal proof", http.StatusUnauthorized)
			return
		}
		peer = leaf
	}
	if peer != nil {
		if err := verifyCert(peer); err != nil {
			http.Error(response, "valid edge client certificate required for renewal", http.StatusUnauthorized)
			return
		}
	}
	csr, err := x509.ParseCertificateRequest(der)
	if err != nil || csr.CheckSignature() != nil {
		http.Error(response, "invalid signed certificate request", http.StatusBadRequest)
		return
	}
	signEdgeCert(response, r, peer, csr)
}

// verifyCert verifies the edge certificate by CA certificate when edge certificates rotate.
func verifyCert(cert *x509.Certificate) error {
	roots := x509.NewCertPool()
	ok := roots.AppendCertsFromPEM(pem.EncodeToMemory(&pem.Block{Type: certutil.CertificateBlockType, Bytes: hubconfig.Config.Ca}))
	if !ok {
		return fmt.Errorf("failed to parse root certificate")
	}
	opts := x509.VerifyOptions{
		Roots:     roots,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	if _, err := cert.Verify(opts); err != nil {
		return fmt.Errorf("failed to verify edge certificate: %v", err)
	}
	return nil
}

// verifyAuthorization verifies the token from EdgeCore CSR
func verifyAuthorization(w http.ResponseWriter, r *http.Request) bool {
	authorizationHeader := r.Header.Get("authorization")
	if authorizationHeader == "" {
		w.WriteHeader(http.StatusUnauthorized)
		if _, err := w.Write([]byte("Invalid authorization token")); err != nil {
			klog.Errorf("failed to write http response, err: %v", err)
		}
		return false
	}
	bearerToken := strings.Split(authorizationHeader, " ")
	if len(bearerToken) != 2 {
		w.WriteHeader(http.StatusUnauthorized)
		if _, err := w.Write([]byte("Invalid authorization token")); err != nil {
			klog.Errorf("failed to write http response, err: %v", err)
		}
		return false
	}
	token, err := jwt.Parse(bearerToken[1], func(token *jwt.Token) (interface{}, error) {
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("there was an error")
		}
		caKey := hubconfig.Config.CaKey
		return caKey, nil
	})
	if err != nil {
		if err == jwt.ErrSignatureInvalid {
			w.WriteHeader(http.StatusUnauthorized)
			if _, err := w.Write([]byte("Invalid authorization token")); err != nil {
				klog.Errorf("Write body error %v", err)
			}
			return false
		}
		w.WriteHeader(http.StatusBadRequest)
		if _, err := w.Write([]byte("Invalid authorization token")); err != nil {
			klog.Errorf("Write body error %v", err)
		}

		return false
	}
	if !token.Valid {
		w.WriteHeader(http.StatusUnauthorized)
		if _, err := w.Write([]byte("Invalid authorization token")); err != nil {
			klog.Errorf("Write body error %v", err)
		}
		return false
	}
	return true
}

// The legacy edge credential is a shared client profile, not a verified
// node name. Renewal must never grant a new identity or a server credential.
func edgeClientSubject(name pkix.Name) bool {
	return name.CommonName == "kubeedge.io" && len(name.Organization) == 1 && name.Organization[0] == "kubeEdge"
}

func keyPinned(pins []string, spki []byte) bool {
	key := fmt.Sprintf("%x", sha256.Sum256(spki))
	for _, pin := range pins {
		if pin == key {
			return true
		}
	}
	return false
}

func signEdgeCert(w http.ResponseWriter, r *http.Request, peer *x509.Certificate, csr *x509.CertificateRequest) {
	usages := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	if value := r.Header.Get("ExtKeyUsages"); value != "" {
		if err := json.Unmarshal([]byte(value), &usages); err != nil || len(usages) == 0 {
			http.Error(w, "invalid requested usages", http.StatusBadRequest)
			return
		}
	}
	node := r.Header.Get(constants.NodeName)
	pins := hubconfig.Config.DomainCertificateSyncNodeKeyPins[node]
	if peer != nil || len(pins) > 0 {
		if node == "" || (peer != nil && (peer.IsCA || !edgeClientSubject(peer.Subject))) || !edgeClientSubject(csr.Subject) ||
			len(usages) != 1 || usages[0] != x509.ExtKeyUsageClientAuth {
			http.Error(w, "renewal requires the existing edge client identity and usage", http.StatusForbidden)
			return
		}
		if peer != nil && len(pins) > 0 && !keyPinned(pins, peer.RawSubjectPublicKeyInfo) {
			http.Error(w, "existing key is outside the configured node key pins", http.StatusForbidden)
			return
		}
	}
	// The node name alone grants no access. Both token enrollment and
	// rotation must prove possession of a configured key in the signed CSR.
	if len(pins) > 0 && !keyPinned(pins, csr.RawSubjectPublicKeyInfo) {
		w.Header().Set(certrotation.PinnedKeyHeader, "true")
		http.Error(w, "a provisioned node key is required", http.StatusForbidden)
		return
	}
	clientCertDER, err := signCerts(csr.Subject, csr.PublicKey, usages)
	if err != nil {
		klog.ErrorS(err, "Failed to issue edge certificate")
		http.Error(w, "edge certificate issuance failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if _, err := w.Write(clientCertDER); err != nil {
		klog.ErrorS(err, "Write edge certificate")
	}
}

// signCerts will create a certificate for EdgeCore
func signCerts(subInfo pkix.Name, pbKey crypto.PublicKey, usages []x509.ExtKeyUsage) ([]byte, error) {
	cfgs := &certutil.Config{
		CommonName:   subInfo.CommonName,
		Organization: subInfo.Organization,
		Usages:       usages,
	}
	clientKey := pbKey

	ca := hubconfig.Config.Ca
	caCert, err := x509.ParseCertificate(ca)
	if err != nil {
		return nil, fmt.Errorf("unable to ParseCertificate: %v", err)
	}

	var caKey crypto.Signer
	caKeyDER := hubconfig.Config.CaKey
	caKey, err = x509.ParseECPrivateKey(caKeyDER)
	if err != nil {
		caKey, err = x509.ParsePKCS1PrivateKey(caKeyDER)
		if err != nil {
			return nil, fmt.Errorf("unable to Parse PrivateKey: %v", err)
		}
	}

	edgeCertSigningDuration := hubconfig.Config.CloudHub.EdgeCertSigningDuration
	certDER, err := NewCertFromCa(cfgs, caCert, clientKey, caKey, edgeCertSigningDuration) //crypto.Signer(caKey)
	if err != nil {
		return nil, fmt.Errorf("unable to NewCertFromCa: %v", err)
	}

	return certDER, err
}

// PrepareAllCerts check whether the certificates exist in the local directory,
// and then check whether certificates exist in the secret, generate if they don't exist
func PrepareAllCerts() error {
	// Check whether the ca exists in the local directory
	if hubconfig.Config.Ca == nil && hubconfig.Config.CaKey == nil {
		var caDER, caKeyDER []byte
		klog.Info("Ca and CaKey don't exist in local directory, and will read from the secret")
		// Check whether the ca exists in the secret
		caSecret, err := GetSecret(CaSecretName, stateNamespace())
		if err != nil {
			klog.Info("Ca and CaKey don't exist in the secret, and will be created by CloudCore")
			var caKey crypto.Signer
			caDER, caKey, err = NewCertificateAuthorityDer()
			if err != nil {
				klog.Errorf("failed to create Certificate Authority, error: %v", err)
				return err
			}

			caKeyDER, err = x509.MarshalECPrivateKey(caKey.(*ecdsa.PrivateKey))
			if err != nil {
				klog.Errorf("failed to convert an EC private key to SEC 1, ASN.1 DER form, error: %v", err)
				return err
			}

			err = CreateCaSecret(caDER, caKeyDER)
			if err != nil {
				klog.Errorf("failed to create ca to secrets, error: %v", err)
				return err
			}
		} else {
			caDER = caSecret.Data[CaDataName]
			caKeyDER = caSecret.Data[CaKeyDataName]
		}
		UpdateConfig(caDER, caKeyDER, nil, nil)
	} else {
		// HubConfig has been initialized
		if err := CreateCaSecret(hubconfig.Config.Ca, hubconfig.Config.CaKey); err != nil {
			klog.Errorf("failed to save ca and key to the secret, error: %v", err)
			return err
		}
	}

	// Check whether the CloudCore certificates exist in the local directory
	if hubconfig.Config.Key == nil && hubconfig.Config.Cert == nil {
		klog.Infof("CloudCoreCert and key don't exist in local directory, and will read from the secret")
		// Check whether the CloudCore certificates exist in the secret
		var certDER, keyDER []byte
		cloudSecret, err := GetSecret(CloudCoreSecretName, stateNamespace())
		if err != nil {
			klog.Info("CloudCoreCert and key don't exist in the secret, and will be signed by CA")
			certDER, keyDER, err = SignCerts()
			if err != nil {
				klog.Errorf("failed to sign a certificate, error: %v", err)
				return err
			}

			err = CreateCloudCoreSecret(certDER, keyDER)
			if err != nil {
				klog.Errorf("failed to save CloudCore cert and key to secret, error: %v", err)
				return err
			}
		} else {
			certDER = cloudSecret.Data[CloudCoreCertName]
			keyDER = cloudSecret.Data[CloudCoreKeyDataName]
		}
		UpdateConfig(nil, nil, certDER, keyDER)
	} else {
		// HubConfig has been initialized
		if err := CreateCloudCoreSecret(hubconfig.Config.Cert, hubconfig.Config.Key); err != nil {
			klog.Errorf("failed to save CloudCore cert to secret, error: %v", err)
			return err
		}
	}
	return nil
}
