/*
Copyright 2021 The KubeEdge Authors.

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

package validation

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/kubeedge/kubeedge/pkg/apis/componentconfig/cloudcore/v1alpha1"
)

func TestValidateCloudCoreConfiguration(t *testing.T) {
	dir := t.TempDir()

	ef, err := os.CreateTemp(dir, "existFile")
	if err != nil {
		t.Errorf("create temp file failed: %v", err)
		return
	}

	config := v1alpha1.NewDefaultCloudCoreConfig()
	config.Modules.CloudHub.UnixSocket.Address = "unix://" + ef.Name()
	config.KubeAPIConfig.KubeConfig = ef.Name()

	errList := ValidateCloudCoreConfiguration(config)
	if len(errList) > 0 {
		t.Errorf("cloudcore configuration is not correct: %v", errList)
	}
}

func TestValidateDomainCertificateConfig(t *testing.T) {
	valid := *v1alpha1.NewDefaultCloudCoreConfig().Modules.CloudHub
	valid.UnixSocket.Address = "unix://" + filepath.Join(t.TempDir(), "cloudhub.sock")
	valid.DomainCertificateSyncNamespace = "cert-catalog"
	valid.DomainCertificateSyncSourceNamespaces = []string{"app-certs"}
	for _, tc := range []struct {
		name, field string
		edit        func(*v1alpha1.CloudHub)
	}{
		{"valid", "", func(*v1alpha1.CloudHub) {}},
		{"orphaned sources", "domainCertificateSyncNamespace", func(c *v1alpha1.CloudHub) { c.DomainCertificateSyncNamespace = "" }},
		{"orphaned pins", "domainCertificateSyncNamespace", func(c *v1alpha1.CloudHub) {
			c.DomainCertificateSyncNamespace = ""
			c.DomainCertificateSyncSourceNamespaces = nil
			c.DomainCertificateSyncNodeKeyPins = map[string][]string{"edge": {"pin"}}
		}},
		{"default state overlaps catalog", "stateNamespace", func(c *v1alpha1.CloudHub) { c.DomainCertificateSyncNamespace = "kubeedge" }},
		{"default state overlaps source", "stateNamespace", func(c *v1alpha1.CloudHub) { c.DomainCertificateSyncSourceNamespaces = []string{"kubeedge"} }},
		{"catalog overlaps source", "domainCertificateSyncSourceNamespaces[0]", func(c *v1alpha1.CloudHub) {
			c.DomainCertificateSyncSourceNamespaces = []string{c.DomainCertificateSyncNamespace}
		}},
		{"dedicated state", "", func(c *v1alpha1.CloudHub) { c.StateNamespace = "core-state" }},
		{"state overlaps catalog", "stateNamespace", func(c *v1alpha1.CloudHub) { c.StateNamespace = c.DomainCertificateSyncNamespace }},
		{"state overlaps source", "stateNamespace", func(c *v1alpha1.CloudHub) { c.StateNamespace = c.DomainCertificateSyncSourceNamespaces[0] }},
		{"missing allowlist", "domainCertificateSyncSourceNamespaces", func(c *v1alpha1.CloudHub) { c.DomainCertificateSyncSourceNamespaces = nil }},
		{"invalid catalog", "domainCertificateSyncNamespace", func(c *v1alpha1.CloudHub) { c.DomainCertificateSyncNamespace = "Bad_Namespace" }},
		{"disabled CloudHub", "domainCertificateSyncNamespace", func(c *v1alpha1.CloudHub) { c.Enable = false }},
		{"QUIC enabled", "domainCertificateSyncNamespace", func(c *v1alpha1.CloudHub) { q := *c.Quic; q.Enable = true; c.Quic = &q }},
		{"WebSocket disabled", "domainCertificateSyncNamespace", func(c *v1alpha1.CloudHub) { w := *c.WebSocket; w.Enable = false; c.WebSocket = &w }},
		{"legacy QUIC unchanged", "", func(c *v1alpha1.CloudHub) {
			c.DomainCertificateSyncNamespace = ""
			c.DomainCertificateSyncSourceNamespaces = nil
			q := *c.Quic
			q.Enable = true
			c.Quic = &q
		}},
		{"tiny route limit", "domainCertificateSyncMaxRoutes", func(c *v1alpha1.CloudHub) { c.DomainCertificateSyncMaxRoutes = 31 }},
		{"negative delivery rate", "domainCertificateSyncMessagesPerSecond", func(c *v1alpha1.CloudHub) { c.DomainCertificateSyncMessagesPerSecond = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.edit(&cfg)
			errs := ValidateModuleCloudHub(cfg)
			if tc.field == "" {
				if len(errs) != 0 {
					t.Fatalf("valid config rejected: %v", errs)
				}
			} else if len(errs) != 1 || errs[0].Field != "modules.cloudHub."+tc.field {
				t.Fatalf("want one error for %s, got %v", tc.field, errs)
			}
		})
	}
}

func TestOnDemandRequiresExplicitNamespace(t *testing.T) {
	hub := v1alpha1.NewDefaultCloudCoreConfig().Modules.CloudHub
	hub.UnixSocket.Address = "unix://" + filepath.Join(t.TempDir(), "cloudhub.sock")
	hub.ObjectSyncOnDemand = true
	errs := ValidateModuleCloudHub(*hub)
	if len(errs) != 1 || errs[0].Field != "modules.cloudHub.objectSyncNamespace" {
		t.Fatalf("unscoped on-demand config should fail: %v", errs)
	}
	hub.ObjectSyncNamespace = "canary"
	if errs := ValidateModuleCloudHub(*hub); len(errs) != 0 {
		t.Fatalf("scoped on-demand config should be accepted: %v", errs)
	}
}

func TestDomainCertificateSyncExcludesDynamicController(t *testing.T) {
	for _, tc := range []struct {
		certificates, dynamic, blocked bool
	}{
		{true, true, true},
		{true, false, false},
		{false, true, false},
		{false, false, false},
	} {
		cfg := v1alpha1.NewDefaultCloudCoreConfig()
		dir := t.TempDir()
		cfg.Modules.CloudHub.UnixSocket.Address = "unix://" + filepath.Join(dir, "cloudhub.sock")
		cfg.KubeAPIConfig.KubeConfig = filepath.Join(dir, "kubeconfig")
		if err := os.WriteFile(cfg.KubeAPIConfig.KubeConfig, nil, 0600); err != nil {
			t.Fatal(err)
		}
		if tc.certificates {
			cfg.Modules.CloudHub.DomainCertificateSyncNamespace = "cert-catalog"
			cfg.Modules.CloudHub.DomainCertificateSyncSourceNamespaces = []string{"app-certs"}
		}
		cfg.Modules.DynamicController.Enable = tc.dynamic
		errs := ValidateCloudCoreConfiguration(cfg)
		if tc.blocked {
			if len(errs) != 1 || errs[0].Field != "modules.dynamicController.enable" || errs[0].Type != field.ErrorTypeForbidden {
				t.Fatalf("expected mutually exclusive config to be rejected, got %v", errs)
			}
		} else if len(errs) != 0 {
			t.Fatalf("unrelated configurations should still be accepted, got %v", errs)
		}
	}
}

func TestValidateCertificateNodeKeyPins(t *testing.T) {
	first, second := strings.Repeat("a", 64), strings.Repeat("b", 64)
	cfg := *v1alpha1.NewDefaultCloudCoreConfig().Modules.CloudHub
	cfg.UnixSocket.Address = "unix://" + filepath.Join(t.TempDir(), "cloudhub.sock")
	cfg.DomainCertificateSyncNamespace = "cert-catalog"
	cfg.DomainCertificateSyncSourceNamespaces = []string{"app-certs"}
	for _, tc := range []struct {
		name      string
		pins      map[string][]string
		wantError string
	}{
		{"none", nil, ""},
		{"overlapping rotation on one node", map[string][]string{"node-a": {first, second}}, ""},
		{"same key across nodes", map[string][]string{"node-a": {first}, "node-b": {first}}, "already pinned"},
		{"duplicate key on one node", map[string][]string{"node-a": {first, first}}, "Duplicate value"},
		{"empty key list", map[string][]string{"node-a": nil}, "at least one"},
		{"invalid node", map[string][]string{"Not_A_Node": {first}}, "subdomain"},
		{"invalid hash", map[string][]string{"node-a": {strings.Repeat("z", 64)}}, "lowercase hex"},
		{"uppercase hash", map[string][]string{"node-a": {strings.ToUpper(first)}}, "lowercase hex"},
		{"short hash", map[string][]string{"node-a": {first[:63]}}, "lowercase hex"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg.DomainCertificateSyncNodeKeyPins = tc.pins
			errs := ValidateModuleCloudHub(cfg)
			if tc.wantError == "" {
				if len(errs) != 0 {
					t.Fatalf("valid pin config rejected: %v", errs)
				}
				return
			}
			if len(errs) != 1 || !strings.HasPrefix(errs[0].Field, "modules.cloudHub.domainCertificateSyncNodeKeyPins") ||
				!strings.Contains(errs[0].Error(), tc.wantError) {
				t.Fatalf("expected pin config error containing %q, got %v", tc.wantError, errs)
			}
		})
	}
}

func TestValidateModuleCloudHub(t *testing.T) {
	dir := t.TempDir()

	ef, err := os.CreateTemp(dir, "existFile")
	if err != nil {
		t.Errorf("create temp file failed: %v", err)
		return
	}
	unixAddr := "unix://" + ef.Name()

	cases := []struct {
		name     string
		input    v1alpha1.CloudHub
		expected field.ErrorList
	}{
		{
			name: "case1 not enabled",
			input: v1alpha1.CloudHub{
				Enable: false,
			},
			expected: field.ErrorList{},
		},
		{
			name: "case2 invalid https port",
			input: v1alpha1.CloudHub{
				Enable: true,
				HTTPS: &v1alpha1.CloudHubHTTPS{
					Port: 0,
				},
				WebSocket: &v1alpha1.CloudHubWebSocket{
					Port:    10002,
					Address: "127.0.0.1",
				},
				Quic: &v1alpha1.CloudHubQUIC{
					Port:    10002,
					Address: "127.0.0.1",
				},
				UnixSocket: &v1alpha1.CloudHubUnixSocket{
					Address: unixAddr,
				},
				TokenRefreshDuration: 1,
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("port"), uint32(0), "must be between 1 and 65535, inclusive")},
		},
		{
			name: "case3 invalid websocket port",
			input: v1alpha1.CloudHub{
				Enable: true,
				HTTPS: &v1alpha1.CloudHubHTTPS{
					Port: 10000,
				},
				WebSocket: &v1alpha1.CloudHubWebSocket{
					Port:    0,
					Address: "127.0.0.1",
				},
				Quic: &v1alpha1.CloudHubQUIC{
					Port:    10002,
					Address: "127.0.0.1",
				},
				UnixSocket: &v1alpha1.CloudHubUnixSocket{
					Address: unixAddr,
				},
				TokenRefreshDuration: 1,
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("port"), uint32(0), "must be between 1 and 65535, inclusive")},
		},
		{
			name: "case4 invalid websocket addr",
			input: v1alpha1.CloudHub{
				Enable: true,
				HTTPS: &v1alpha1.CloudHubHTTPS{
					Port: 10000,
				},
				WebSocket: &v1alpha1.CloudHubWebSocket{
					Port:    10002,
					Address: "xxx.xxx.xxx.xxx",
				},
				Quic: &v1alpha1.CloudHubQUIC{
					Port:    10002,
					Address: "127.0.0.1",
				},
				UnixSocket: &v1alpha1.CloudHubUnixSocket{
					Address: unixAddr,
				},
				TokenRefreshDuration: 1,
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("Address"), "xxx.xxx.xxx.xxx", "must be a valid IP address, (e.g. 10.9.8.7)")},
		},
		{
			name: "case5 invalid quic port",
			input: v1alpha1.CloudHub{
				Enable: true,
				HTTPS: &v1alpha1.CloudHubHTTPS{
					Port: 10000,
				},
				WebSocket: &v1alpha1.CloudHubWebSocket{
					Port:    10002,
					Address: "127.0.0.1",
				},
				Quic: &v1alpha1.CloudHubQUIC{
					Port:    0,
					Address: "127.0.0.1",
				},
				UnixSocket: &v1alpha1.CloudHubUnixSocket{
					Address: unixAddr,
				},
				TokenRefreshDuration: 1,
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("port"), uint32(0), "must be between 1 and 65535, inclusive")},
		},
		{
			name: "case6 invalid websocket addr",
			input: v1alpha1.CloudHub{
				Enable: true,
				HTTPS: &v1alpha1.CloudHubHTTPS{
					Port: 10000,
				},
				WebSocket: &v1alpha1.CloudHubWebSocket{
					Port:    10002,
					Address: "127.0.0.1",
				},
				Quic: &v1alpha1.CloudHubQUIC{
					Port:    10002,
					Address: "xxx.xxx.xxx.xxx",
				},
				UnixSocket: &v1alpha1.CloudHubUnixSocket{
					Address: unixAddr,
				},
				TokenRefreshDuration: 1,
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("Address"), "xxx.xxx.xxx.xxx", "must be a valid IP address, (e.g. 10.9.8.7)")},
		},
		{
			name: "case7 invalid unixSocketAddress",
			input: v1alpha1.CloudHub{
				Enable: true,
				HTTPS: &v1alpha1.CloudHubHTTPS{
					Port: 10000,
				},
				WebSocket: &v1alpha1.CloudHubWebSocket{
					Port:    10002,
					Address: "127.0.0.1",
				},
				Quic: &v1alpha1.CloudHubQUIC{
					Port:    10002,
					Address: "127.0.0.1",
				},
				UnixSocket: &v1alpha1.CloudHubUnixSocket{
					Address: "var/lib/kubeedge/kubeedge.sock",
				},
				TokenRefreshDuration: 1,
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("address"),
				"var/lib/kubeedge/kubeedge.sock", "unixSocketAddress must has prefix unix://")},
		},
		{
			name: "case8 invalid TokenRefreshDuration",
			input: v1alpha1.CloudHub{
				Enable: true,
				HTTPS: &v1alpha1.CloudHubHTTPS{
					Port: 10000,
				},
				WebSocket: &v1alpha1.CloudHubWebSocket{
					Port:    10002,
					Address: "127.0.0.1",
				},
				Quic: &v1alpha1.CloudHubQUIC{
					Port:    10002,
					Address: "127.0.0.1",
				},
				UnixSocket: &v1alpha1.CloudHubUnixSocket{
					Address: unixAddr,
				},
				TokenRefreshDuration: 0,
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("TokenRefreshDuration"),
				time.Duration(0), "TokenRefreshDuration must be positive")},
		},
	}

	for _, c := range cases {
		if result := ValidateModuleCloudHub(c.input); !reflect.DeepEqual(result, c.expected) {
			t.Errorf("%v: expected %v, but got %v", c.name, c.expected, result)
		}
	}
}

func TestValidateModuleEdgeController(t *testing.T) {
	cases := []struct {
		name     string
		input    v1alpha1.EdgeController
		expected field.ErrorList
	}{
		{
			name: "case1 not enabled",
			input: v1alpha1.EdgeController{
				Enable:              false,
				NodeUpdateFrequency: 0,
			},
			expected: field.ErrorList{},
		},
		{
			name: "case2 NodeUpdateFrequency not legal",
			input: v1alpha1.EdgeController{
				Enable:              true,
				NodeUpdateFrequency: 0,
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("NodeUpdateFrequency"), int32(0),
				"NodeUpdateFrequency need > 0")},
		},
		{
			name: "case3 all ok",
			input: v1alpha1.EdgeController{
				Enable:              true,
				NodeUpdateFrequency: 10,
			},
			expected: field.ErrorList{},
		},
	}

	for _, c := range cases {
		if result := ValidateModuleEdgeController(c.input); !reflect.DeepEqual(result, c.expected) {
			t.Errorf("%v: expected %v, but got %v", c.name, c.expected, result)
		}
	}
}

func TestValidateModuleDeviceController(t *testing.T) {
	cases := []struct {
		name     string
		input    v1alpha1.DeviceController
		expected field.ErrorList
	}{
		{
			name: "case1 not enabled",
			input: v1alpha1.DeviceController{
				Enable: false,
			},
			expected: field.ErrorList{},
		},
		{
			name: "case2 all ok",
			input: v1alpha1.DeviceController{
				Enable: true,
			},
			expected: field.ErrorList{},
		},
	}

	for _, c := range cases {
		if result := ValidateModuleDeviceController(c.input); !reflect.DeepEqual(result, c.expected) {
			t.Errorf("%v: expected %v, but got %v", c.name, c.expected, result)
		}
	}
}

func TestValidateModuleSyncController(t *testing.T) {
	cases := []struct {
		name     string
		input    v1alpha1.SyncController
		expected field.ErrorList
	}{
		{
			name: "case1 not enabled",
			input: v1alpha1.SyncController{
				Enable: false,
			},
			expected: field.ErrorList{},
		},
		{
			name: "case2 all ok",
			input: v1alpha1.SyncController{
				Enable: true,
			},
			expected: field.ErrorList{},
		},
	}

	for _, c := range cases {
		if result := ValidateModuleSyncController(c.input); !reflect.DeepEqual(result, c.expected) {
			t.Errorf("%v: expected %v, but got %v", c.name, c.expected, result)
		}
	}
}

func TestValidateModuleDynamicController(t *testing.T) {
	cases := []struct {
		name     string
		input    v1alpha1.DynamicController
		expected field.ErrorList
	}{
		{
			name: "case1 not enabled",
			input: v1alpha1.DynamicController{
				Enable: false,
			},
			expected: field.ErrorList{},
		},
		{
			name: "case2 all ok",
			input: v1alpha1.DynamicController{
				Enable: true,
			},
			expected: field.ErrorList{},
		},
	}

	for _, c := range cases {
		if result := ValidateModuleDynamicController(c.input); !reflect.DeepEqual(result, c.expected) {
			t.Errorf("%v: expected %v, but got %v", c.name, c.expected, result)
		}
	}
}

func TestValidateModuleCloudStream(t *testing.T) {
	dir := t.TempDir()

	ef, err := os.CreateTemp(dir, "existFile")
	if err != nil {
		t.Errorf("create temp file failed: %v", err)
		return
	}

	nonexistentDir := filepath.Join(dir, "not_exist_dir")
	notExistFile := filepath.Join(nonexistentDir, "not_exist_file")

	cases := []struct {
		name     string
		input    v1alpha1.CloudStream
		expected field.ErrorList
	}{
		{
			name: "case1 not enable",
			input: v1alpha1.CloudStream{
				Enable: false,
			},
			expected: field.ErrorList{},
		},
		{
			name: "case2 TLSStreamPrivateKeyFile not exist",
			input: v1alpha1.CloudStream{
				Enable:                  true,
				TLSStreamPrivateKeyFile: notExistFile,
				TLSStreamCertFile:       ef.Name(),
				TLSStreamCAFile:         ef.Name(),
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("TLSStreamPrivateKeyFile"), notExistFile,
				"TLSStreamPrivateKeyFile not exist")},
		},
		{
			name: "case3 TLSStreamCertFile not exist",
			input: v1alpha1.CloudStream{
				Enable:                  true,
				TLSStreamPrivateKeyFile: ef.Name(),
				TLSStreamCertFile:       notExistFile,
				TLSStreamCAFile:         ef.Name(),
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("TLSStreamCertFile"), notExistFile,
				"TLSStreamCertFile not exist")},
		},
		{
			name: "case4 TLSStreamCAFile not exist",
			input: v1alpha1.CloudStream{
				Enable:                  true,
				TLSStreamPrivateKeyFile: ef.Name(),
				TLSStreamCertFile:       ef.Name(),
				TLSStreamCAFile:         notExistFile,
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("TLSStreamCAFile"), notExistFile,
				"TLSStreamCAFile not exist")},
		},
		{
			name: "case5 all ok",
			input: v1alpha1.CloudStream{
				Enable:                  true,
				TLSStreamPrivateKeyFile: ef.Name(),
				TLSStreamCertFile:       ef.Name(),
				TLSStreamCAFile:         ef.Name(),
			},
			expected: field.ErrorList{},
		},
	}

	for _, c := range cases {
		if result := ValidateModuleCloudStream(c.input); !reflect.DeepEqual(result, c.expected) {
			t.Errorf("%v: expected %v, but got %v", c.name, c.expected, result)
		}
	}
}

func TestValidateKubeAPIConfig(t *testing.T) {
	dir := t.TempDir()

	ef, err := os.CreateTemp(dir, "existFile")
	if err != nil {
		t.Errorf("create temp file failed: %v", err)
		return
	}

	nonexistentDir := filepath.Join(dir, "not_exist_dir")
	notExistFile := filepath.Join(nonexistentDir, "not_exist_file")

	cases := []struct {
		name     string
		input    v1alpha1.KubeAPIConfig
		expected field.ErrorList
	}{
		{
			name: "case1 not abs path",
			input: v1alpha1.KubeAPIConfig{
				KubeConfig: ".",
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("kubeconfig"), ".",
				"kubeconfig need abs path")},
		},
		{
			name: "case2 file not exist",
			input: v1alpha1.KubeAPIConfig{
				KubeConfig: notExistFile,
			},
			expected: field.ErrorList{field.Invalid(field.NewPath("kubeconfig"), notExistFile,
				"kubeconfig not exist")},
		},
		{
			name: "case3 all ok",
			input: v1alpha1.KubeAPIConfig{
				KubeConfig: ef.Name(),
			},
			expected: field.ErrorList{},
		},
	}

	for _, c := range cases {
		if result := ValidateKubeAPIConfig(c.input); !reflect.DeepEqual(result, c.expected) {
			t.Errorf("%v: expected %v, but got %v", c.name, c.expected, result)
		}
	}
}

func TestValidateCommonConfig(t *testing.T) {
	tests := []struct {
		name         string
		commonConfig v1alpha1.CommonConfig
		expectedErr  bool
	}{
		{
			name: "invalid metric server addr",
			commonConfig: v1alpha1.CommonConfig{
				MonitorServer: v1alpha1.MonitorServer{
					BindAddress: "xxx.xxx.xxx.xxx:9091",
				},
			},
			expectedErr: true,
		},
		{
			name: "invalid metric server port",
			commonConfig: v1alpha1.CommonConfig{
				MonitorServer: v1alpha1.MonitorServer{
					BindAddress: "127.0.0.1:88888",
				},
			},
			expectedErr: true,
		},
		{
			name: "valid metric server config",
			commonConfig: v1alpha1.CommonConfig{
				MonitorServer: v1alpha1.MonitorServer{
					BindAddress: "127.0.0.1:9091",
				},
			},
			expectedErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			errList := ValidateCommonConfig(tt.commonConfig)
			if len(errList) == 0 && tt.expectedErr {
				t.Errorf("ValidateCommonConfig expected get err, but errList is nil")
			}

			if len(errList) != 0 && !tt.expectedErr {
				t.Errorf("ValidateCommonConfig expected get no err, but errList is not nil")
			}
		})
	}
}

func TestValidateLegacyBroadcastJournalMaxRoutes(t *testing.T) {
	cfg := *v1alpha1.NewDefaultCloudCoreConfig().Modules.CloudHub
	cfg.UnixSocket.Address = "unix://" + filepath.Join(t.TempDir(), "cloudhub.sock")
	cfg.ObjectSyncOnDemand = true
	cfg.ObjectSyncNamespace = "workload"
	for _, tc := range []struct {
		name, journal, field string
		limit                int
	}{
		{"default", "journal", "", 0},
		{"one slot per bucket", "journal", "", 32},
		{"expanded", "journal", "", 20000},
		{"negative", "journal", "legacyBroadcastCertificateJournalMaxRoutes", -1},
		{"below one slot per bucket", "journal", "legacyBroadcastCertificateJournalMaxRoutes", 31},
		{"requires journal", "", "legacyBroadcastCertificateJournalNamespace", 20000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg.LegacyBroadcastCertificateJournalNamespace = tc.journal
			cfg.LegacyBroadcastCertificateJournalMaxRoutes = tc.limit
			errs := ValidateModuleCloudHub(cfg)
			if tc.field == "" {
				if len(errs) != 0 {
					t.Fatalf("valid configuration rejected: %v", errs)
				}
			} else if len(errs) != 1 || errs[0].Field != "modules.cloudHub."+tc.field {
				t.Fatalf("expected an error for %s, got %v", tc.field, errs)
			}
		})
	}
}

func TestTerminatingPodReplaySelector(t *testing.T) {
	hub := v1alpha1.NewDefaultCloudCoreConfig().Modules.CloudHub
	hub.UnixSocket.Address = "unix://" + filepath.Join(t.TempDir(), "cloudhub.sock")
	hub.ObjectSyncNamespace = "default"
	for _, tc := range []struct {
		raw           string
		demand, valid bool
	}{
		{"", false, true}, {"drained=yes", false, false}, {" ", true, false}, {"bad===", true, false}, {"drained=yes", true, true}, {"node-role.kubernetes.io/edge", true, true},
	} {
		hub.TerminatingPodReplayNodeSelector = tc.raw
		hub.ObjectSyncOnDemand = tc.demand
		if errs := ValidateModuleCloudHub(*hub); (len(errs) == 0) != tc.valid {
			t.Errorf("selector %q onDemand %v: %v", tc.raw, tc.demand, errs)
		}
	}
}
