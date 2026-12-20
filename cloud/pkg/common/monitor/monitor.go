/*
Copyright 2022 The KubeEdge Authors.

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

package monitor

import (
	"context"
	"net/http"
	"net/http/pprof"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/client_golang/prometheus/push"
	mikunode "github.com/qbox/mikud-live/common/node"
	"k8s.io/klog/v2"

	beehivecontext "github.com/kubeedge/beehive/pkg/core/context"
	config "github.com/kubeedge/kubeedge/pkg/apis/componentconfig/cloudcore/v1alpha1"
)

const (
	metricNamespace = "KeRuntime" // "KubeEdge"

	// CloudHubSubsystem - subsystem name used by CloudHub
	CloudHubSubsystem = "CloudHub"
)

var (
	ObjectSyncCollectionBlocked = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: metricNamespace, Subsystem: CloudHubSubsystem, Name: "objectsync_collection_blocked_total",
		Help: "Rejected reliable checkpoint collection requests on an on-demand replica.",
	})
	ObjectSyncPointRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricNamespace, Subsystem: CloudHubSubsystem, Name: "objectsync_point_requests_total",
		Help: "Bounded on-demand checkpoint operations, including local queue budget expirations before an HTTP request.",
	}, []string{"operation", "result"})
	ObjectSyncDeliveryEvents = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricNamespace, Subsystem: CloudHubSubsystem, Name: "objectsync_delivery_events_total",
		Help: "On-demand delivery, checkpoint persistence and deferred delete cleanup outcomes.",
	}, []string{"result"})
	ObjectSyncDeferredDeleteBacklog = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: metricNamespace, Subsystem: CloudHubSubsystem, Name: "objectsync_deferred_delete_backlog",
		Help: "Acknowledged checkpoint deletions queued or running in the replica-local deferred cleanup worker.",
	})
	ObjectSyncAPIPermissionDegraded = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricNamespace, Subsystem: CloudHubSubsystem, Name: "objectsync_api_permission_degraded",
		Help: "1 when the latest explicit permission result for the on-demand checkpoint operation was unauthorized or forbidden, 0 after a successful call.",
	}, []string{"operation"})
	ObjectSyncOnDemand = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: metricNamespace, Subsystem: CloudHubSubsystem, Name: "objectsync_on_demand",
		Help: "1 when on-demand checkpoints are enabled; this mode has no offline reconciliation.",
	})
	DomainCertificateCatalogHealthy = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: metricNamespace, Subsystem: CloudHubSubsystem, Name: "domain_certificate_catalog_healthy",
		Help: "Domain certificate catalog health: -2 CloudHub disabled, -1 certificate sync disabled, 0 initializing/degraded, 1 reconciled without errors or quota rejects.",
	})
	DomainCertificateBlockedSessions = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricNamespace, Subsystem: CloudHubSubsystem, Name: "domain_certificate_blocked_sessions",
		Help: "Active CloudHub sessions currently blocked from receiving managed certificate updates, by reason.",
	}, []string{"reason"})
	DomainCertificateNodeBindingRejections = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricNamespace, Subsystem: CloudHubSubsystem, Name: "domain_certificate_node_binding_rejections_total",
		Help: "Pinned-node connections and directed certificate updates rejected for lack of verified node identity.",
	}, []string{"action"})
	LegacyCertificateJournalHealthy = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: metricNamespace, Subsystem: CloudHubSubsystem, Name: "legacy_certificate_journal_healthy",
		Help: "Legacy broadcast route journal status: -1 disabled, 0 degraded or initializing, 1 reconciled (possibly quota-limited).",
	})
	LegacyCertificateJournalQuotaBlocked = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: metricNamespace, Subsystem: CloudHubSubsystem, Name: "legacy_certificate_journal_quota_blocked",
		Help: "1 when configured legacy certificate journal quota currently restricts new routes.",
	})
	LegacyCertificateJournalRoutes = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: metricNamespace, Subsystem: CloudHubSubsystem, Name: "legacy_certificate_journal_routes",
		Help: "Number of durable historical routes in the last successfully reconciled legacy certificate journal.",
	})
	ConnectedNodes = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Subsystem: CloudHubSubsystem,
			Name:      "connected_nodes",
			Help:      "Number of nodes that connected to the cloudHub instance",
		},
	)
)

var registerOnce sync.Once
var pushCollectors struct {
	sync.RWMutex
	collectors []prometheus.Collector
}

// RegisterPushCollector registers a collector for both the HTTP metrics
// endpoint and the Pushgateway exporter.
func RegisterPushCollector(collector prometheus.Collector) error {
	if err := prometheus.Register(collector); err != nil {
		return err
	}
	pushCollectors.Lock()
	pushCollectors.collectors = append(pushCollectors.collectors, collector)
	pushCollectors.Unlock()
	return nil
}

// UnregisterPushCollector removes a collector from both metric exporters.
func UnregisterPushCollector(collector prometheus.Collector) bool {
	if !prometheus.Unregister(collector) {
		return false
	}
	pushCollectors.Lock()
	defer pushCollectors.Unlock()
	for i, registered := range pushCollectors.collectors {
		if registered == collector {
			pushCollectors.collectors = append(pushCollectors.collectors[:i], pushCollectors.collectors[i+1:]...)
			break
		}
	}
	return true
}

func registeredPushCollectors() []prometheus.Collector {
	pushCollectors.RLock()
	defer pushCollectors.RUnlock()
	return append([]prometheus.Collector(nil), pushCollectors.collectors...)
}

// registerMetrics register all metrics.
func registerMetrics() {
	registerOnce.Do(func() {
		prometheus.MustRegister(
			ConnectedNodes, LegacyCertificateJournalHealthy, LegacyCertificateJournalQuotaBlocked, LegacyCertificateJournalRoutes,
			DomainCertificateCatalogHealthy, DomainCertificateBlockedSessions, DomainCertificateNodeBindingRejections,
			ObjectSyncCollectionBlocked, ObjectSyncPointRequests, ObjectSyncDeliveryEvents, ObjectSyncDeferredDeleteBacklog, ObjectSyncOnDemand, ObjectSyncAPIPermissionDegraded,
		)
	})
}

func InstallHandlerForPProf(mux *http.ServeMux) {
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
}

func loopPrometheusPush(config config.MonitorServer) {
	conf := config.Prometheus
	if conf.IntervalS <= 0 {
		conf.IntervalS = 10
	}
	for range time.Tick(time.Duration(conf.IntervalS) * time.Second) {
		pusher := push.New(conf.Server, conf.Job).
			Collector(ConnectedNodes).
			Collector(LegacyCertificateJournalHealthy).
			Collector(LegacyCertificateJournalQuotaBlocked).
			Collector(LegacyCertificateJournalRoutes).
			Collector(DomainCertificateCatalogHealthy).
			Collector(DomainCertificateBlockedSessions).
			Collector(DomainCertificateNodeBindingRejections).
			Collector(ObjectSyncCollectionBlocked).
			Collector(ObjectSyncPointRequests).
			Collector(ObjectSyncDeliveryEvents).
			Collector(ObjectSyncDeferredDeleteBacklog).
			Collector(ObjectSyncOnDemand).
			Collector(ObjectSyncAPIPermissionDegraded)
		for _, collector := range registeredPushCollectors() {
			pusher = pusher.Collector(collector)
		}
		err := pusher.Grouping("instance", mikunode.GetNodeId()).Push()
		if err != nil {
			klog.Errorf("prometheus push failed:%v", err)
		}
	}
}

// ServeMonitor serve monitoring metric.
func ServeMonitor(config config.MonitorServer) {
	registerMetrics()

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	if config.EnableProfiling {
		InstallHandlerForPProf(mux)
	}

	s := http.Server{
		Addr:    config.BindAddress,
		Handler: mux,
	}

	go func() {
		ctx := beehivecontext.GetContext()
		<-ctx.Done()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := s.Shutdown(ctx); err != nil {
			klog.Errorf("Server shutdown failed: %v", err)
		}
	}()

	go loopPrometheusPush(config)

	klog.Infof("starting monitor server on addr: %s", config.BindAddress)
	klog.Exit(s.ListenAndServe())
}
