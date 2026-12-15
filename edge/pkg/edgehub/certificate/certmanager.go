package certificate

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	nethttp "net/http"
	"os"
	"strings"
	"time"

	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/cert"
	"k8s.io/client-go/util/keyutil"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/common/certrotation"
	"github.com/kubeedge/kubeedge/common/constants"
	"github.com/kubeedge/kubeedge/edge/pkg/edgehub/common/certutil"
	"github.com/kubeedge/kubeedge/edge/pkg/edgehub/common/http"
	"github.com/kubeedge/kubeedge/pkg/apis/componentconfig/edgecore/v1alpha2"
)

// jitteryDuration uses some jitter to set the rotation threshold so each node
// will rotate at approximately 70-90% of the total lifetime of the
// certificate.  With jitter, if a number of nodes are added to a cluster at
// approximately the same time (such as cluster creation time), they won't all
// try to rotate certificates at the same time for the rest of the life of the
// cluster.
//
// This function is represented as a variable to allow replacement during testing.
var jitteryDuration = func(totalDuration float64) time.Duration {
	return wait.Jitter(time.Duration(totalDuration), 0.2) - time.Duration(totalDuration*0.3)
}

var CleanupTokenChan = make(chan struct{}, 1)

type CertManager struct {
	RotateCertificates bool
	NodeName           string
	CR                 *x509.CertificateRequest

	caFile   string
	certFile string
	keyFile  string

	token string
	// Set to time.Now but can be stubbed out for testing
	now func() time.Time

	caURL   string
	certURL string
	Done    chan struct{}
}

// NewCertManager creates a CertManager for edge certificate management according to EdgeHub config
func NewCertManager(edgehub v1alpha2.EdgeHub, nodename string) CertManager {
	certReq := &x509.CertificateRequest{
		Subject: pkix.Name{
			Country:      []string{"CN"},
			Organization: []string{"kubeEdge"},
			Locality:     []string{"Hangzhou"},
			Province:     []string{"Zhejiang"},
			CommonName:   "kubeedge.io",
		},
	}
	return CertManager{
		RotateCertificates: edgehub.RotateCertificates,
		NodeName:           nodename,
		token:              edgehub.Token,
		CR:                 certReq,
		caFile:             edgehub.TLSCAFile,
		certFile:           edgehub.TLSCertFile,
		keyFile:            edgehub.TLSPrivateKeyFile,
		now:                time.Now,
		caURL:              edgehub.HTTPServer + constants.DefaultCAURL,
		certURL:            edgehub.HTTPServer + constants.DefaultCertURL,
		Done:               make(chan struct{}),
	}
}

// Start starts the CertManager
func (cm *CertManager) Start() {
	current, err := cm.getCurrent()
	if err != nil {
		if err := cm.applyCerts(); err != nil {
			klog.Exitf("Error: %v", err)
		}
		CleanupTokenChan <- struct{}{}
	} else if !cm.now().Before(current.Leaf.NotAfter) && cm.token != "" {
		// Only an explicitly supplied bootstrap credential can re-enroll an
		// expired node. Keep the existing files if authorization fails.
		if err := cm.applyCerts(); err != nil {
			klog.ErrorS(err, "Re-enrollment of expired edge certificate failed")
		} else {
			CleanupTokenChan <- struct{}{}
		}
	}
	if cm.RotateCertificates {
		cm.rotate()
	}
}

// getCurrent returns current edge certificate
func (cm *CertManager) getCurrent() (*tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(cm.certFile, cm.keyFile)
	if err != nil {
		return nil, err
	}
	certs, err := x509.ParseCertificates(cert.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("unable to parse certificate data: %v", err)
	}
	cert.Leaf = certs[0]
	return &cert, nil
}

// applyCerts realizes the certificate application by token
func (cm *CertManager) applyCerts() error {
	cacert, err := GetCACert(cm.caURL)
	if err != nil {
		return fmt.Errorf("failed to get CA certificate, err: %v", err)
	}

	// validate the CA certificate by hashcode
	tokenParts := strings.Split(cm.token, ".")
	if len(tokenParts) != 4 {
		return fmt.Errorf("token credentials are in the wrong format")
	}
	ok, _, _ := ValidateCACerts(cacert, tokenParts[0])
	if !ok {
		return fmt.Errorf("bootstrap CA fingerprint mismatch")
	}

	ca, err := x509.ParseCertificate(cacert)
	if err != nil {
		return fmt.Errorf("failed to parse the CA certificate, error: %v", err)
	}

	// get the edge.crt
	caPem := pem.EncodeToMemory(&pem.Block{Bytes: cacert, Type: cert.CertificateBlockType})
	pk, edgeCert, err := cm.GetEdgeCert(cm.certURL, caPem, tls.Certificate{}, strings.Join(tokenParts[1:], "."))
	if err != nil {
		return fmt.Errorf("failed to get edge certificate from the cloudcore, error: %v", err)
	}

	// save the edge.crt to the file
	crt, err := x509.ParseCertificate(edgeCert)
	if err != nil {
		return err
	}
	if err := certutil.WriteCert(cm.caFile, ca); err != nil {
		return fmt.Errorf("save the CA certificate: %w", err)
	}
	if err = cm.saveEdgeCertificate(pk, crt); err != nil {
		return fmt.Errorf("failed to save the edge key and certificate to file: %s, error: %v", cm.certFile, err)
	}

	return nil
}

// rotate starts edge certificate rotation process
func (cm *CertManager) rotate() {
	klog.Infof("Certificate rotation is enabled.")
	go wait.Forever(func() {
		deadline, err := cm.nextRotationDeadline()
		if err != nil {
			klog.Errorf("failed to get next rotation deadline:%v", err)
		}
		if sleepInterval := deadline.Sub(cm.now()); sleepInterval > 0 {
			klog.V(2).Infof("Waiting %v for next certificate rotation", sleepInterval)

			timer := time.NewTimer(sleepInterval)
			defer timer.Stop()

			<-timer.C // unblock when deadline expires
		}

		backoff := wait.Backoff{
			Duration: 2 * time.Second,
			Factor:   2,
			Jitter:   0.1,
			Steps:    5,
		}
		if err := wait.ExponentialBackoff(backoff, cm.rotateCert); err != nil {
			utilruntime.HandleError(fmt.Errorf("reached backoff limit, still unable to rotate certs: %v", err))
			wait.PollInfinite(32*time.Second, cm.rotateCert)
		}
	}, time.Second)
}

// nextRotationDeadline returns the rotation deadline. It is different in every rotation.
func (cm *CertManager) nextRotationDeadline() (time.Time, error) {
	cert, err := cm.getCurrent()
	if err != nil {
		return time.Time{}, fmt.Errorf("faild to get current certificate")
	}
	notAfter := cert.Leaf.NotAfter
	totalDuration := float64(notAfter.Sub(cert.Leaf.NotBefore))
	deadline := cert.Leaf.NotBefore.Add(jitteryDuration(totalDuration))
	klog.V(2).Infof("Certificate expiration is %v, rotation deadline is %v", notAfter, deadline)

	return deadline, nil
}

// rotateCert realizes the specific process of edge certificate rotation.
func (cm *CertManager) rotateCert() (bool, error) {
	klog.Infof("Rotating certificates")

	tlsCert, err := cm.getCurrent()
	if err != nil {
		klog.Errorf("failed to get current certificate:%v", err)
		return false, nil
	}
	caPem, err := cm.getCA()
	if err != nil {
		klog.Errorf("failed to get CA certificate locally:%v", err)
		return false, nil
	}
	pk, edgecert, err := cm.GetEdgeCert(cm.certURL, caPem, *tlsCert, "")
	if err != nil {
		klog.Errorf("failed to get edge certificate from CloudCore:%v", err)
		return false, nil
	}
	// save the edge.crt to the file
	cert, err := x509.ParseCertificate(edgecert)
	if err != nil {
		klog.Errorf("failed to parse edge certificate:%v", err)
		return false, nil
	}
	if err = cm.saveEdgeCertificate(pk, cert); err != nil {
		klog.Errorf("failed to save edge key and certificate:%v", err)
		return false, nil
	}

	klog.Info("succeeded to rotate certificate")

	cm.Done <- struct{}{}

	return true, nil
}

// getCA returns the CA in pem format.
func (cm *CertManager) getCA() ([]byte, error) {
	return os.ReadFile(cm.caFile)
}

// GetCACert gets the cloudcore CA certificate
func GetCACert(url string) ([]byte, error) {
	client := http.NewHTTPClient()
	req, err := http.BuildRequest(nethttp.MethodGet, url, nil, "", "")
	if err != nil {
		return nil, err
	}
	res, err := http.SendRequest(req, client)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	caCert, err := io.ReadAll(io.LimitReader(res.Body, constants.MaxRespBodyLength))
	if err != nil {
		return nil, err
	}

	return caCert, nil
}

var errPinnedKeyRequired = errors.New("cloudcore requires the provisioned node key")

// GetEdgeCert normally generates a new ECDSA key. A nil key on success
// means the issuer required the existing key, which must stay in place.
func (cm *CertManager) GetEdgeCert(url string, capem []byte, cert tls.Certificate, token string) (*ecdsa.PrivateKey, []byte, error) {
	pk, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	der, err := cm.requestEdgeCert(url, capem, cert, token, pk)
	if err == nil {
		return pk, der, nil
	}
	if !errors.Is(err, errPinnedKeyRequired) {
		return nil, nil, err
	}

	// Only retry once, with a freshly signed CSR for the pinned key.
	// Token-based recovery can use a pre-provisioned key without sending
	// an expired leaf as a TLS credential.
	existing := cert.PrivateKey
	if token != "" {
		existing, err = keyutil.PrivateKeyFromFile(cm.keyFile)
		if err != nil {
			return nil, nil, fmt.Errorf("load provisioned edge key: %w", err)
		}
	}
	signer, ok := existing.(crypto.Signer)
	if !ok {
		return nil, nil, errPinnedKeyRequired
	}
	der, err = cm.requestEdgeCert(url, capem, cert, token, signer)
	return nil, der, err
}

func (cm *CertManager) saveEdgeCertificate(key *ecdsa.PrivateKey, leaf *x509.Certificate) error {
	if key != nil {
		return certutil.WriteKeyAndCert(cm.keyFile, cm.certFile, key, leaf)
	}
	// Do not replace a provisioned key, even if it is mounted read-only.
	return certutil.WriteCert(cm.certFile, leaf)
}

func (cm *CertManager) requestEdgeCert(url string, capem []byte, cert tls.Certificate, token string, key crypto.Signer) ([]byte, error) {
	csr, err := x509.CreateCertificateRequest(rand.Reader, cm.CR, key)
	if err != nil {
		return nil, fmt.Errorf("failed to create CSR: %w", err)
	}
	client, err := http.NewHTTPClientWithCA(capem, cert)
	if err != nil {
		return nil, fmt.Errorf("failed to create http client:%v", err)
	}

	req, err := http.BuildRequest(nethttp.MethodGet, url, bytes.NewReader(csr), token, cm.NodeName)
	if err != nil {
		return nil, fmt.Errorf("failed to generate http request:%v", err)
	}

	defer client.CloseIdleConnections()
	if req.URL.Scheme != "https" {
		return nil, fmt.Errorf("edge certificate requests require HTTPS")
	}
	if token == "" {
		proof, err := certrotation.Sign(cert, cm.NodeName, csr, cm.now())
		if err != nil {
			return nil, fmt.Errorf("sign certificate renewal: %w", err)
		}
		req.Header.Set(certrotation.Header, proof)
	}
	res, err := http.SendRequest(req, client)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()

	content, err := io.ReadAll(io.LimitReader(res.Body, constants.MaxRespBodyLength))
	if err != nil {
		return nil, err
	}
	if res.StatusCode == nethttp.StatusForbidden && res.Header.Get(certrotation.PinnedKeyHeader) == "true" {
		return nil, errPinnedKeyRequired
	}
	if res.StatusCode != nethttp.StatusOK {
		return nil, fmt.Errorf("edge certificate request returned HTTP %d", res.StatusCode)
	}
	// The TLS terminator is not the issuer. Accept only the requested
	// client key and subject under the configured CloudCore CA.
	leaf, err := x509.ParseCertificate(content)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(capem) {
		return nil, fmt.Errorf("invalid CloudCore CA")
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		return nil, fmt.Errorf("verify issued edge certificate: %w", err)
	}
	spki, err := x509.MarshalPKIXPublicKey(key.Public())
	if err != nil {
		return nil, err
	}
	if leaf.IsCA || !bytes.Equal(leaf.RawSubjectPublicKeyInfo, spki) || leaf.Subject.CommonName != cm.CR.Subject.CommonName ||
		len(leaf.Subject.Organization) != 1 || len(cm.CR.Subject.Organization) != 1 || leaf.Subject.Organization[0] != cm.CR.Subject.Organization[0] ||
		len(leaf.ExtKeyUsage) != 1 || leaf.ExtKeyUsage[0] != x509.ExtKeyUsageClientAuth {
		return nil, fmt.Errorf("issued edge certificate does not match client CSR")
	}
	return content, nil
}

// ValidateCACerts validates the CA certificate by hash code
func ValidateCACerts(cacerts []byte, hash string) (bool, string, string) {
	if len(cacerts) == 0 && hash == "" {
		return true, "", ""
	}

	newHash := hashCA(cacerts)
	return hash == newHash, hash, newHash
}

func hashCA(cacerts []byte) string {
	digest := sha256.Sum256(cacerts)
	return hex.EncodeToString(digest[:])
}
