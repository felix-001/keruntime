package httpserver

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/golang-jwt/jwt"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"

	hubconfig "github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/config"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/client"
)

func stateNamespace() string {
	return hubconfig.Config.ResolvedStateNamespace()
}

const (
	TokenSecretName      string = hubconfig.TokenSecretName
	TokenDataName        string = hubconfig.TokenDataName
	CaSecretName         string = hubconfig.CaSecretName
	CloudCoreSecretName  string = hubconfig.CloudCoreSecretName
	CaDataName           string = "cadata"
	CaKeyDataName        string = hubconfig.CaKeyDataName
	CloudCoreCertName    string = "cloudcoredata"
	CloudCoreKeyDataName string = hubconfig.CloudCoreKeyDataName
)

func GetSecret(secretName string, ns string) (*corev1.Secret, error) {
	cli := client.GetKubeClient()
	return cli.CoreV1().Secrets(ns).Get(context.Background(), secretName, metav1.GetOptions{})
}

// CreateSecret creates a secret
func CreateSecret(secret *corev1.Secret, ns string) error {
	cli := client.GetKubeClient()
	if err := CreateNamespaceIfNeeded(cli, ns); err != nil {
		return fmt.Errorf("failed to create Namespace kubeedge, error: %v", err)
	}
	if _, err := cli.CoreV1().Secrets(ns).Create(context.Background(), secret, metav1.CreateOptions{}); err != nil {
		if errors.IsAlreadyExists(err) {
			if secret.ObjectMeta.Name == TokenSecretName {
				// Keep valid bootstrap credentials stable across restarts, but
				// never leave an expired, CloudCore-managed token in place forever.
				if _, err := replaceExpiredToken(cli, secret); err != nil {
					klog.ErrorS(err, "Could not refresh the expired edge enrollment token")
				}
				return nil
			}
			if _, err := cli.CoreV1().Secrets(ns).Update(context.Background(), secret, metav1.UpdateOptions{}); err != nil {
				return fmt.Errorf("failed to update the secret, namespace: %s, name: %s, err: %v", ns, secret.Name, err)
			}
		} else {
			return fmt.Errorf("failed to create the secret, namespace: %s, name: %s, err: %v", ns, secret.Name, err)
		}
	}
	return nil
}

// replaceExpiredToken conditionally updates the token field in place. A
// concurrent winner will be seen on the next GET and its valid token kept.
func replaceExpiredToken(cli kubernetes.Interface, next *corev1.Secret) (time.Time, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	secrets := cli.CoreV1().Secrets(next.Namespace)
	var expires time.Time
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current, err := secrets.Get(ctx, TokenSecretName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if current.DeletionTimestamp != nil || (current.Immutable != nil && *current.Immutable) ||
			current.Labels["updatedBy"] == "" || current.Labels["updatedTime"] == "" {
			return nil
		}
		parts := strings.SplitN(string(current.Data[TokenDataName]), ".", 2)
		if len(parts) != 2 || parts[0] != getCaHash() {
			return nil
		}
		claims := &jwt.StandardClaims{}
		parser := jwt.Parser{ValidMethods: []string{jwt.SigningMethodHS256.Alg()}}
		_, err = parser.ParseWithClaims(parts[1], claims, func(*jwt.Token) (interface{}, error) {
			return getCaKey(), nil
		})
		if err == nil && claims.ExpiresAt > 0 {
			// Existing credentials can expire between two normal checks.
			expires = time.Unix(claims.ExpiresAt+1, 0)
			return nil
		}
		// Signature errors (including an expired token from another issuer)
		// fail closed. Only expiry alone authorizes replacing the value.
		if invalid, ok := err.(*jwt.ValidationError); !ok || invalid.Errors != jwt.ValidationErrorExpired {
			return nil
		}
		current.Data[TokenDataName] = next.Data[TokenDataName]
		current.Labels["updatedTime"] = next.Labels["updatedTime"]
		current.Labels["updatedBy"] = next.Labels["updatedBy"]
		_, err = secrets.Update(ctx, current, metav1.UpdateOptions{})
		return err
	})
	return expires, err
}

func CreateTokenSecret(caHashAndToken []byte, cloudcoreID string) error {
	return CreateSecret(enrollmentSecret(caHashAndToken, cloudcoreID), stateNamespace())
}

func enrollmentSecret(caHashAndToken []byte, cloudcoreID string) *corev1.Secret {
	ns := stateNamespace()
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      TokenSecretName,
			Namespace: ns,
			Labels: map[string]string{
				"updatedTime": strconv.Itoa(int(time.Now().Unix())),
				"updatedBy":   cloudcoreID,
			},
		},
		Data: map[string][]byte{
			TokenDataName: caHashAndToken,
		},
		StringData: map[string]string{},
		Type:       "Opaque",
	}
}

func CreateCaSecret(certDER, key []byte) error {
	ns := stateNamespace()
	caSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      CaSecretName,
			Namespace: ns,
		},
		Data: map[string][]byte{
			CaDataName:    certDER,
			CaKeyDataName: key,
		},
		StringData: map[string]string{},
		Type:       "Opaque",
	}
	return CreateSecret(caSecret, ns)
}

func CreateCloudCoreSecret(certDER, key []byte) error {
	ns := stateNamespace()
	cloudCoreCert := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      CloudCoreSecretName,
			Namespace: ns,
		},
		Data: map[string][]byte{
			CloudCoreCertName:    certDER,
			CloudCoreKeyDataName: key,
		},
		StringData: map[string]string{},
		Type:       "Opaque",
	}
	return CreateSecret(cloudCoreCert, ns)
}

func CreateNamespaceIfNeeded(cli kubernetes.Interface, ns string) error {
	c := cli.CoreV1()
	if _, err := c.Namespaces().Get(context.Background(), ns, metav1.GetOptions{}); err == nil {
		return nil
	}
	newNs := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: ns,
		},
	}
	_, err := c.Namespaces().Create(context.Background(), newNs, metav1.CreateOptions{})
	if err != nil && errors.IsAlreadyExists(err) {
		err = nil
	}
	return err
}
