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

package validation

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/labels"
	kubevalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/klog/v2"
	netutils "k8s.io/utils/net"

	"github.com/kubeedge/kubeedge/pkg/apis/componentconfig/cloudcore/v1alpha1"
	utilvalidation "github.com/kubeedge/kubeedge/pkg/util/validation"
)

// ValidateCloudCoreConfiguration validates `c` and returns an errorList if it is invalid
func ValidateCloudCoreConfiguration(c *v1alpha1.CloudCoreConfig) field.ErrorList {
	allErrs := field.ErrorList{}
	allErrs = append(allErrs, ValidateKubeAPIConfig(*c.KubeAPIConfig)...)
	allErrs = append(allErrs, ValidateCommonConfig(*c.CommonConfig)...)
	allErrs = append(allErrs, ValidateModuleCloudHub(*c.Modules.CloudHub)...)
	allErrs = append(allErrs, ValidateModuleEdgeController(*c.Modules.EdgeController)...)
	allErrs = append(allErrs, ValidateModuleDeviceController(*c.Modules.DeviceController)...)
	allErrs = append(allErrs, ValidateModuleSyncController(*c.Modules.SyncController)...)
	allErrs = append(allErrs, ValidateModuleDynamicController(*c.Modules.DynamicController)...)
	if c.Modules.CloudHub.DomainCertificateSyncNamespace != "" && c.Modules.DynamicController.Enable {
		allErrs = append(allErrs, field.Forbidden(field.NewPath("modules", "dynamicController", "enable"),
			"must be disabled with domain certificate sync: its edge-facing Kubernetes API can bypass managed Secret delivery restrictions"))
	}
	if !c.Modules.CloudHub.ObjectSyncOnDemand && c.Modules.CloudHub.ObjectSyncNamespace != "" && c.Modules.DynamicController.Enable {
		allErrs = append(allErrs, field.Forbidden(field.NewPath("modules", "dynamicController", "enable"),
			"must be disabled with namespaced ObjectSync"))
	}
	if c.Modules.CloudHub.ObjectSyncOnDemand {
		if c.Modules.SyncController.Enable {
			allErrs = append(allErrs, field.Forbidden(field.NewPath("modules", "syncController", "enable"),
				"must be disabled with on-demand ObjectSync; offline reconciliation is not available"))
		}
		if c.Modules.DynamicController.Enable {
			allErrs = append(allErrs, field.Forbidden(field.NewPath("modules", "dynamicController", "enable"),
				"must be disabled with on-demand ObjectSync"))
		}
	}
	if c.Modules.CloudHub.TerminatingPodReplayNodeSelector != "" && !c.Modules.EdgeController.Enable {
		allErrs = append(allErrs, field.Forbidden(field.NewPath("modules", "cloudHub", "terminatingPodReplayNodeSelector"),
			"requires EdgeController"))
	}
	if c.Modules.CloudHub.LegacyBroadcastCertificateJournalNamespace != "" && !c.Modules.EdgeController.Enable {
		allErrs = append(allErrs, field.Forbidden(field.NewPath("modules", "cloudHub", "legacyBroadcastCertificateJournalNamespace"),
			"requires the existing EdgeController delivery path"))
	}
	allErrs = append(allErrs, ValidateModuleCloudStream(*c.Modules.CloudStream)...)
	return allErrs
}

func ValidateCommonConfig(c v1alpha1.CommonConfig) field.ErrorList {
	return validateHostPort(c.MonitorServer.BindAddress, field.NewPath("monitorServer.bindAddress"))
}

func validateHostPort(input string, fldPath *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	hostIP, port, err := net.SplitHostPort(input)
	if err != nil {
		allErrs = append(allErrs, field.Invalid(fldPath, input, "must be IP:port"))
		return allErrs
	}

	if ip := netutils.ParseIPSloppy(hostIP); ip == nil {
		allErrs = append(allErrs, field.Invalid(fldPath, hostIP, "must be a valid IP"))
	}

	if p, err := strconv.Atoi(port); err != nil {
		allErrs = append(allErrs, field.Invalid(fldPath, port, "must be a valid port"))
	} else if p < 1 || p > 65535 {
		allErrs = append(allErrs, field.Invalid(fldPath, port, "must be a valid port"))
	}

	return allErrs
}

// ValidateModuleCloudHub validates `c` and returns an errorList if it is invalid
func ValidateModuleCloudHub(c v1alpha1.CloudHub) field.ErrorList {
	catalogPath := field.NewPath("modules", "cloudHub", "domainCertificateSyncNamespace")
	objectSyncPath := field.NewPath("modules", "cloudHub", "objectSyncNamespace")
	onDemandPath := field.NewPath("modules", "cloudHub", "objectSyncOnDemand")
	allErrs := field.ErrorList{}
	if raw := c.TerminatingPodReplayNodeSelector; raw != "" {
		path := field.NewPath("modules", "cloudHub", "terminatingPodReplayNodeSelector")
		if selector, err := labels.Parse(raw); err != nil || selector.Empty() {
			allErrs = append(allErrs, field.Invalid(path, raw, "must be an explicit node label selector"))
		}
		if !c.Enable || !c.ObjectSyncOnDemand || c.ObjectSyncNamespace == "" {
			allErrs = append(allErrs, field.Forbidden(path, "requires CloudHub and namespaced on-demand ObjectSync"))
		}
	}
	journalPath := field.NewPath("modules", "cloudHub", "legacyBroadcastCertificateJournalNamespace")
	if n := c.LegacyBroadcastCertificateJournalMaxRoutes; n != 0 {
		limitPath := field.NewPath("modules", "cloudHub", "legacyBroadcastCertificateJournalMaxRoutes")
		if c.LegacyBroadcastCertificateJournalNamespace == "" {
			allErrs = append(allErrs, field.Required(journalPath, "required when a journal route limit is configured"))
		}
		if n < 32 {
			allErrs = append(allErrs, field.Invalid(limitPath, n, "must be at least 32 (one slot per hash bucket), or zero for no route quota"))
		}
	}
	if ns := c.LegacyBroadcastCertificateJournalNamespace; ns != "" {
		path := journalPath
		if !c.Enable || !c.ObjectSyncOnDemand || c.ObjectSyncNamespace == "" {
			allErrs = append(allErrs, field.Forbidden(path, "requires CloudHub and namespaced on-demand ObjectSync"))
		}
		for _, reason := range kubevalidation.IsDNS1123Label(ns) {
			allErrs = append(allErrs, field.Invalid(path, ns, reason))
		}
		if ns == c.ResolvedStateNamespace() || ns == c.ObjectSyncNamespace || ns == c.DomainCertificateSyncNamespace {
			allErrs = append(allErrs, field.Forbidden(path, "must be distinct from state, workload, and certificate catalog namespaces"))
		}
		for _, source := range c.DomainCertificateSyncSourceNamespaces {
			if ns == source || source == c.ObjectSyncNamespace {
				allErrs = append(allErrs, field.Forbidden(path, "must not overlap the dedicated certificate stream"))
				break
			}
		}
	}
	if c.DomainCertificateSyncNamespace == "" &&
		(len(c.DomainCertificateSyncSourceNamespaces) != 0 || len(c.DomainCertificateSyncNodeKeyPins) != 0) {
		allErrs = append(allErrs, field.Required(catalogPath, "required when certificate source namespaces or node key pins are configured"))
	}
	if !c.Enable {
		if c.DomainCertificateSyncNamespace != "" {
			allErrs = append(allErrs, field.Forbidden(catalogPath, "requires CloudHub to be enabled"))
		}
		if c.ObjectSyncNamespace != "" {
			allErrs = append(allErrs, field.Forbidden(objectSyncPath, "requires CloudHub to be enabled"))
		}
		if c.ObjectSyncOnDemand {
			allErrs = append(allErrs, field.Forbidden(onDemandPath, "requires CloudHub to be enabled"))
		}
		return allErrs
	}
	if c.ObjectSyncOnDemand && c.ObjectSyncNamespace == "" {
		allErrs = append(allErrs, field.Required(objectSyncPath, "on-demand ObjectSync requires an explicit workload namespace"))
	}
	if namespace := c.ObjectSyncNamespace; namespace != "" {
		for _, reason := range kubevalidation.IsDNS1123Label(namespace) {
			allErrs = append(allErrs, field.Invalid(objectSyncPath, namespace, reason))
		}
	}
	statePath := field.NewPath("modules", "cloudHub", "stateNamespace")
	if namespace := c.StateNamespace; namespace != "" {
		for _, reason := range kubevalidation.IsDNS1123Label(namespace) {
			allErrs = append(allErrs, field.Invalid(statePath, namespace, reason))
		}
	}
	if namespace := c.DomainCertificateSyncNamespace; namespace != "" {
		for _, reason := range kubevalidation.IsDNS1123Label(namespace) {
			allErrs = append(allErrs, field.Invalid(catalogPath, namespace, reason))
		}
		hubPath := field.NewPath("modules", "cloudHub")
		if !c.WebSocket.Enable || c.Quic.Enable {
			allErrs = append(allErrs, field.Forbidden(catalogPath, "requires WebSocket enabled and QUIC disabled: the bundled QUIC transport cannot authenticate client certificates"))
		}
		sourcesPath := hubPath.Child("domainCertificateSyncSourceNamespaces")
		if len(c.DomainCertificateSyncSourceNamespaces) == 0 {
			allErrs = append(allErrs, field.Required(sourcesPath, "provide an explicit allowlist of certificate Secret namespaces"))
		}
		stateNamespace := c.ResolvedStateNamespace()
		if stateNamespace == namespace {
			allErrs = append(allErrs, field.Forbidden(statePath, "must be separate from the certificate catalog namespace"))
		}
		seen := make(map[string]bool)
		for i, source := range c.DomainCertificateSyncSourceNamespaces {
			for _, reason := range kubevalidation.IsDNS1123Label(source) {
				allErrs = append(allErrs, field.Invalid(sourcesPath.Index(i), source, reason))
			}
			if source == namespace && !seen[source] {
				allErrs = append(allErrs, field.Forbidden(sourcesPath.Index(i), "must be separate from the certificate catalog namespace"))
			}
			if stateNamespace == source && !seen[source] {
				allErrs = append(allErrs, field.Forbidden(statePath, "must be separate from certificate source namespaces"))
			}
			if seen[source] {
				allErrs = append(allErrs, field.Duplicate(sourcesPath.Index(i), source))
			}
			seen[source] = true
		}
		allErrs = append(allErrs, validateCertificateNodeKeyPins(c.DomainCertificateSyncNodeKeyPins, hubPath.Child("domainCertificateSyncNodeKeyPins"))...)
		if n := c.DomainCertificateSyncMaxRoutes; n != 0 && n < 32 {
			allErrs = append(allErrs, field.Invalid(hubPath.Child("domainCertificateSyncMaxRoutes"), n, "must be at least 32 (one slot per hash bucket), or zero to use the default"))
		}
		for _, knob := range []struct {
			name  string
			value int
		}{
			{"domainCertificateSyncMessagesPerSecond", c.DomainCertificateSyncMessagesPerSecond},
			{"domainCertificateSyncBurst", c.DomainCertificateSyncBurst},
		} {
			if knob.value < 0 {
				allErrs = append(allErrs, field.Invalid(hubPath.Child(knob.name), knob.value, "must be positive or zero to use the default"))
			}
		}
	}
	validHTTPSPort := utilvalidation.IsValidPortNum(int(c.HTTPS.Port))
	validWPort := utilvalidation.IsValidPortNum(int(c.WebSocket.Port))
	validAddress := utilvalidation.IsValidIP(c.WebSocket.Address)
	validQPort := utilvalidation.IsValidPortNum(int(c.Quic.Port))
	validQAddress := utilvalidation.IsValidIP(c.Quic.Address)

	if len(validHTTPSPort) > 0 {
		for _, m := range validHTTPSPort {
			allErrs = append(allErrs, field.Invalid(field.NewPath("port"), c.HTTPS.Port, m))
		}
	}
	if len(validWPort) > 0 {
		for _, m := range validWPort {
			allErrs = append(allErrs, field.Invalid(field.NewPath("port"), c.WebSocket.Port, m))
		}
	}
	if len(validAddress) > 0 {
		for _, m := range validAddress {
			allErrs = append(allErrs, field.Invalid(field.NewPath("Address"), c.WebSocket.Address, m))
		}
	}
	if len(validQPort) > 0 {
		for _, m := range validQPort {
			allErrs = append(allErrs, field.Invalid(field.NewPath("port"), c.Quic.Port, m))
		}
	}
	if len(validQAddress) > 0 {
		for _, m := range validQAddress {
			allErrs = append(allErrs, field.Invalid(field.NewPath("Address"), c.Quic.Address, m))
		}
	}
	if !strings.HasPrefix(strings.ToLower(c.UnixSocket.Address), "unix://") {
		allErrs = append(allErrs, field.Invalid(field.NewPath("address"),
			c.UnixSocket.Address, "unixSocketAddress must has prefix unix://"))
	}
	s := strings.SplitN(c.UnixSocket.Address, "://", 2)
	if len(s) > 1 && !utilvalidation.FileIsExist(path.Dir(s[1])) {
		if err := os.MkdirAll(path.Dir(s[1]), os.ModePerm); err != nil {
			allErrs = append(allErrs, field.Invalid(field.NewPath("address"),
				c.UnixSocket.Address, fmt.Sprintf("create unixSocketAddress %v dir %v error: %v",
					c.UnixSocket.Address, path.Dir(s[1]), err)))
		}
	}
	if c.TokenRefreshDuration <= 0 {
		allErrs = append(allErrs, field.Invalid(field.NewPath("TokenRefreshDuration"),
			c.TokenRefreshDuration, "TokenRefreshDuration must be positive"))
	}
	return allErrs
}

func validateCertificateNodeKeyPins(pins map[string][]string, path *field.Path) field.ErrorList {
	var errs field.ErrorList
	nodes := make([]string, 0, len(pins))
	for node := range pins {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	owners := make(map[string]string)
	for _, node := range nodes {
		nodePath := path.Key(node)
		for _, reason := range kubevalidation.IsDNS1123Subdomain(node) {
			errs = append(errs, field.Invalid(nodePath, node, reason))
		}
		if len(pins[node]) == 0 {
			errs = append(errs, field.Required(nodePath, "provide at least one trusted client public-key fingerprint"))
		}
		for i, pin := range pins[node] {
			pinPath := nodePath.Index(i)
			if key, err := hex.DecodeString(pin); err != nil || len(key) != sha256.Size || strings.ToLower(pin) != pin {
				errs = append(errs, field.Invalid(pinPath, pin, "must be a lowercase hex SHA-256 digest of the DER SubjectPublicKeyInfo"))
				continue
			}
			if owner, ok := owners[pin]; ok {
				if owner == node {
					errs = append(errs, field.Duplicate(pinPath, pin))
				} else {
					errs = append(errs, field.Invalid(pinPath, pin, fmt.Sprintf("public key already pinned to node %q", owner)))
				}
			} else {
				owners[pin] = node
			}
		}
	}
	return errs
}

// ValidateModuleEdgeController validates `e` and returns an errorList if it is invalid
func ValidateModuleEdgeController(e v1alpha1.EdgeController) field.ErrorList {
	if !e.Enable {
		return field.ErrorList{}
	}
	allErrs := field.ErrorList{}
	if e.NodeUpdateFrequency <= 0 {
		allErrs = append(allErrs, field.Invalid(field.NewPath("NodeUpdateFrequency"), e.NodeUpdateFrequency, "NodeUpdateFrequency need > 0"))
	}
	return allErrs
}

// ValidateModuleDeviceController validates `d` and returns an errorList if it is invalid
func ValidateModuleDeviceController(d v1alpha1.DeviceController) field.ErrorList {
	if !d.Enable {
		return field.ErrorList{}
	}

	allErrs := field.ErrorList{}
	return allErrs
}

// ValidateModuleSyncController validates `d` and returns an errorList if it is invalid
func ValidateModuleSyncController(d v1alpha1.SyncController) field.ErrorList {
	if !d.Enable {
		return field.ErrorList{}
	}

	allErrs := field.ErrorList{}
	return allErrs
}

// ValidateModuleDynamicController validates `d` and returns an errorList if it is invalid
func ValidateModuleDynamicController(d v1alpha1.DynamicController) field.ErrorList {
	if !d.Enable {
		return field.ErrorList{}
	}

	allErrs := field.ErrorList{}
	return allErrs
}

// ValidateModuleCloudStream validates `d` and returns an errorList if it is invalid
func ValidateModuleCloudStream(d v1alpha1.CloudStream) field.ErrorList {
	if !d.Enable {
		return field.ErrorList{}
	}

	allErrs := field.ErrorList{}

	if !utilvalidation.FileIsExist(d.TLSTunnelPrivateKeyFile) {
		klog.Warningf("TLSTunnelPrivateKeyFile does not exist in %s, will load from secret", d.TLSTunnelPrivateKeyFile)
	}
	if !utilvalidation.FileIsExist(d.TLSTunnelCertFile) {
		klog.Warningf("TLSTunnelCertFile does not exist in %s, will load from secret", d.TLSTunnelCertFile)
	}
	if !utilvalidation.FileIsExist(d.TLSTunnelCAFile) {
		klog.Warningf("TLSTunnelCAFile does not exist in %s, will load from secret", d.TLSTunnelCAFile)
	}

	if !utilvalidation.FileIsExist(d.TLSStreamPrivateKeyFile) {
		allErrs = append(allErrs, field.Invalid(field.NewPath("TLSStreamPrivateKeyFile"), d.TLSStreamPrivateKeyFile, "TLSStreamPrivateKeyFile not exist"))
	}
	if !utilvalidation.FileIsExist(d.TLSStreamCertFile) {
		allErrs = append(allErrs, field.Invalid(field.NewPath("TLSStreamCertFile"), d.TLSStreamCertFile, "TLSStreamCertFile not exist"))
	}
	if !utilvalidation.FileIsExist(d.TLSStreamCAFile) {
		allErrs = append(allErrs, field.Invalid(field.NewPath("TLSStreamCAFile"), d.TLSStreamCAFile, "TLSStreamCAFile not exist"))
	}

	return allErrs
}

// ValidateKubeAPIConfig validates `k` and returns an errorList if it is invalid
func ValidateKubeAPIConfig(k v1alpha1.KubeAPIConfig) field.ErrorList {
	allErrs := field.ErrorList{}
	if k.KubeConfig != "" && !filepath.IsAbs(k.KubeConfig) {
		allErrs = append(allErrs, field.Invalid(field.NewPath("kubeconfig"), k.KubeConfig, "kubeconfig need abs path"))
	}
	if k.KubeConfig != "" && !utilvalidation.FileIsExist(k.KubeConfig) {
		allErrs = append(allErrs, field.Invalid(field.NewPath("kubeconfig"), k.KubeConfig, "kubeconfig not exist"))
	}
	return allErrs
}
