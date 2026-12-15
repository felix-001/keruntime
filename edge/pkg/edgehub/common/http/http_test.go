/*
Copyright 2019 The KubeEdge Authors.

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

package http

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"os"
	"reflect"
	"testing"

	"github.com/kubeedge/kubeedge/edge/pkg/common/util"
)

const (
	Path     = "/tmp/kubeedge/testData/"
	BaseName = "edge"
	CertFile = Path + BaseName + ".crt"
	KeyFile  = Path + BaseName + ".key"
	Method   = "GET"
	URL      = "kubeedge.io"
)

// TestNewHttpClient() tests the creation of a new HTTP client
func TestNewHttpClient(t *testing.T) {
	httpClient := NewHTTPClient()
	if httpClient == nil {
		t.Fatal("Failed to build HTTP client")
	}
}

// TestNewHTTPSClient() tests the creation of a new HTTPS client with proper values
func TestNewHTTPSClient(t *testing.T) {
	err := util.GenerateTestCertificate(Path, BaseName, BaseName)
	if err != nil {
		t.Errorf("Error in generating fake certificates: %v", err)
		return
	}
	certificate, err := tls.LoadX509KeyPair(CertFile, KeyFile)
	if err != nil {
		t.Errorf("Error in loading key pair: %v", err)
		return
	}
	type args struct {
		certFile string
		keyFile  string
	}
	tests := []struct {
		name    string
		args    args
		want    *http.Client
		wantErr bool
	}{
		{
			name: "TestNewHTTPSClient: ",
			args: args{
				keyFile:  KeyFile,
				certFile: CertFile,
			},
			want: &http.Client{
				Transport: &http.Transport{
					TLSClientConfig: &tls.Config{
						RootCAs:      x509.NewCertPool(),
						Certificates: []tls.Certificate{certificate},
						MinVersion:   tls.VersionTLS12,
						CipherSuites: []uint16{
							tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
						},
						InsecureSkipVerify: true},
				},
				Timeout: connectTimeout,
			},
			wantErr: false,
		},
		{
			name: "Wrong path given while getting HTTPS client",
			args: args{
				keyFile:  "WrongKeyFilePath",
				certFile: "WrongCertFilePath",
			},
			want:    nil,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewHTTPSClient(tt.args.certFile, tt.args.keyFile)
			if (err != nil) != tt.wantErr {
				t.Errorf("NewHTTPSClient() error = %v, expectedError = %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("NewHTTPSClient() = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestNewHTTPClientWithCA() tests the creation of a new HTTP using filled capem
func TestNewHTTPClientWithCA(t *testing.T) {
	if err := util.GenerateTestCertificate(Path, BaseName, BaseName); err != nil {
		t.Fatal(err)
	}
	capem, err := os.ReadFile(CertFile)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewHTTPClientWithCA(nil, tls.Certificate{}); err == nil {
		t.Fatal("missing CloudCore CA accepted")
	}
	c, err := NewHTTPClientWithCA(capem, tls.Certificate{})
	if err != nil {
		t.Fatal(err)
	}
	cfg := c.Transport.(*http.Transport).TLSClientConfig
	if cfg.InsecureSkipVerify || cfg.MinVersion < tls.VersionTLS12 || len(cfg.Certificates) != 0 ||
		c.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
		t.Fatal("unexpected bootstrap transport policy")
	}
	pair, err := tls.LoadX509KeyPair(CertFile, KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	c, err = NewHTTPClientWithCA(capem, pair)
	if err != nil {
		t.Fatal(err)
	}
	cfg = c.Transport.(*http.Transport).TLSClientConfig
	if !reflect.DeepEqual(cfg.Certificates, []tls.Certificate{pair}) || cfg.InsecureSkipVerify {
		t.Fatal("rotation must verify the server and supply the existing client certificate")
	}
}

// TestBuildRequest() tests the process of message building
func TestBuildRequest(t *testing.T) {
	reader := bytes.NewReader([]byte{})
	token := "token"
	nodeName := "name"

	req, err := http.NewRequest(Method, URL, reader)
	if err != nil {
		t.Errorf("Error in creating new http request message: %v", err)
		return
	}
	req.Header.Add("Authorization", "Bearer "+token)
	req.Header.Add("NodeName", nodeName)

	type args struct {
		method   string
		urlStr   string
		body     io.Reader
		token    string
		nodeName string
	}
	tests := []struct {
		name    string
		args    args
		want    *http.Request
		wantErr bool
	}{
		{
			name: "TestBuildRequest: ",
			args: args{
				method:   Method,
				urlStr:   URL,
				body:     reader,
				token:    token,
				nodeName: nodeName,
			},
			want:    req,
			wantErr: false,
		},
		{
			name: "NewRequest failure causes BuildRequest failure: ",
			args: args{
				method:   "INVALID\n",
				urlStr:   URL,
				body:     reader,
				token:    token,
				nodeName: nodeName,
			},
			want:    nil,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := BuildRequest(tt.args.method, tt.args.urlStr, tt.args.body, tt.args.token, tt.args.nodeName)
			if (err != nil) != tt.wantErr {
				t.Errorf("BuildRequest() error = %v, expectedError = %v", err, tt.wantErr)
				return
			}
			//needed to handle failure testcase because can't deep compare field in nil
			if got == tt.want && err != nil && tt.wantErr {
				return
			}
			if !reflect.DeepEqual(got.Header, tt.want.Header) {
				t.Errorf("BuildRequest() Header = %v, want %v", got, tt.want.Header)
			}
			if !reflect.DeepEqual(got.Body, tt.want.Body) {
				t.Errorf("BuildRequest() Body = %v, want %v", got, tt.want.Body)
			}
		})
	}
}

// TestSendRequestFailure() uses fake data and expects function to fail
func TestSendRequestFailure(t *testing.T) {
	httpClient := NewHTTPClient()
	if httpClient == nil {
		t.Fatal("Failed to build HTTP client")
	}

	req, err := http.NewRequest(Method, URL, bytes.NewReader([]byte{}))
	if err != nil {
		t.Errorf("Error in creating new http request message: %v", err)
		return
	}

	resp, respErr := SendRequest(req, httpClient)
	if resp != nil && respErr == nil {
		t.Errorf("Error, response should not come as data is not valid")
	}
	if respErr == nil {
		_ = resp.Body.Close()
	}
}
