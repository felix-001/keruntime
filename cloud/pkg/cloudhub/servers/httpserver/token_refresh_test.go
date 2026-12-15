package httpserver

import (
	"context"
	"testing"
	"time"

	"github.com/golang-jwt/jwt"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	hubconfig "github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/config"
)

func TestRefreshOnlyExpiredManagedEnrollmentTokens(t *testing.T) {
	previous := hubconfig.Config
	t.Cleanup(func() { hubconfig.Config = previous })
	hubconfig.Config.Ca = []byte("test-only CA")
	hubconfig.Config.CaKey = []byte("test-only key")
	makeToken := func(life time.Duration, key []byte) string {
		j := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.StandardClaims{ExpiresAt: time.Now().Add(life).Unix()})
		signed, err := j.SignedString(key)
		if err != nil {
			t.Fatal(err)
		}
		return getCaHash() + "." + signed
	}
	expired := makeToken(-time.Hour, getCaKey())
	valid := makeToken(time.Hour, getCaKey())
	for _, tc := range []struct {
		name, old          string
		unmanaged, replace bool
	}{
		{"valid token survives restart", valid, false, false},
		{"expired managed token", expired, false, true},
		{"operator managed", expired, true, false},
		{"wrong signing key", makeToken(-time.Hour, []byte("different fixture")), false, false},
		{"malformed token", "invalid", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: TokenSecretName, Namespace: "state", Labels: map[string]string{"updatedBy": "a", "updatedTime": "1", "keep": "yes"}}, Data: map[string][]byte{TokenDataName: []byte(tc.old)}}
			if tc.unmanaged {
				delete(old.Labels, "updatedBy")
			}
			next := old.DeepCopy()
			next.Data[TokenDataName] = []byte(makeToken(2*time.Hour, getCaKey()))
			next.Labels["updatedBy"] = "b"
			kube := fake.NewSimpleClientset(old)
			for i := 0; i < 2; i++ {
				if _, err := replaceExpiredToken(kube, next); err != nil {
					t.Fatal(err)
				}
			}
			actual, err := kube.CoreV1().Secrets("state").Get(context.Background(), TokenSecretName, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			want := tc.old
			if tc.replace {
				want = string(next.Data[TokenDataName])
			}
			if string(actual.Data[TokenDataName]) != want || actual.Labels["keep"] != "yes" {
				t.Fatal("unexpected token or metadata change")
			}
			updates := 0
			for _, a := range kube.Actions() {
				if a.GetVerb() == "update" {
					updates++
				}
			}
			if (updates == 1) != tc.replace || updates > 1 {
				t.Fatalf("unexpected update count %d", updates)
			}
		})
	}
}
