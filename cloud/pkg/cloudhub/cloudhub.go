package cloudhub

import (
	"os"

	"golang.org/x/time/rate"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	"github.com/kubeedge/beehive/pkg/core"
	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/checkpoint"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
	hubconfig "github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/config"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/dispatcher"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/handler"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/servers"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/servers/httpserver"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/servers/udsserver"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/session"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/certsync"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/client"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/informers"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/monitor"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/nodeconnection"
	"github.com/kubeedge/kubeedge/cloud/pkg/edgecontroller/constants"
	"github.com/kubeedge/kubeedge/cloud/pkg/sessionmanager"
	commonconstants "github.com/kubeedge/kubeedge/common/constants"
	"github.com/kubeedge/kubeedge/pkg/apis/componentconfig/cloudcore/v1alpha1"
	syncinformers "github.com/kubeedge/kubeedge/pkg/client/informers/externalversions/reliablesyncs/v1alpha1"
	"github.com/kubeedge/viaduct/pkg/conn"
)

var DoneTLSTunnelCerts = make(chan bool, 1)

type cloudHub struct {
	enable               bool
	informersSyncedFuncs []cache.InformerSynced

	messageHandler  handler.Handler
	dispatcher      dispatcher.MessageDispatcher
	certificateSync *certsync.Controller
	legacyJournal   *certsync.LegacyBroadcastJournal
	podReadiness    *podReadinessResync
}

var _ core.Module = (*cloudHub)(nil)

func boolGauge(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

func newCloudHub(modules *v1alpha1.Modules, nodeConnections *nodeconnection.Queue, objectSyncInformer syncinformers.ObjectSyncInformer) *cloudHub {
	sessionManager := sessionmanager.NewSessionManager(modules)

	var messageDispatcher dispatcher.MessageDispatcher
	var checkpointSynced []cache.InformerSynced
	monitor.ObjectSyncOnDemand.Set(0)
	if modules.CloudHub.ObjectSyncOnDemand {
		pointLookup := checkpoint.New(beehiveContext.GetContext(), client.GetDynamicClient(), modules.CloudHub.ObjectSyncNamespace)
		messageDispatcher = dispatcher.NewOnDemandMessageDispatcher(sessionManager, pointLookup, modules.CloudHub.ObjectSyncNamespace)
		monitor.ObjectSyncOnDemand.Set(1)
	} else {
		crdFactory := informers.GetInformersManager().GetKubeEdgeInformerFactory()
		clusterObjectSyncInformer := crdFactory.Reliablesyncs().V1alpha1().ClusterObjectSyncs()
		messageDispatcher = dispatcher.NewMessageDispatcher(
			sessionManager, objectSyncInformer.Lister(),
			clusterObjectSyncInformer.Lister(), client.GetCRDClient(), modules.CloudHub.ObjectSyncNamespace)
		checkpointSynced = []cache.InformerSynced{clusterObjectSyncInformer.Informer().HasSynced, objectSyncInformer.Informer().HasSynced}
	}

	var certificateSync *certsync.Controller
	var certificateRate, certificateRepairRate, certificateRevokeRate *rate.Limiter
	var access func(conn.ConnectionState, string) session.CertificateAccess
	namespace := modules.CloudHub.DomainCertificateSyncNamespace
	if !modules.CloudHub.Enable {
		monitor.DomainCertificateCatalogHealthy.Set(-2)
	} else if namespace == "" {
		monitor.DomainCertificateCatalogHealthy.Set(-1)
	} else {
		core := informers.GetInformersManager().GetKubeInformerFactory().Core().V1()
		secrets, nodes := core.Secrets(), core.Nodes()
		nodeLister, nodesSynced := nodes.Lister(), nodes.Informer().HasSynced
		access = func(state conn.ConnectionState, nodeID string) session.CertificateAccess {
			return certificateAccess(nodeLister, nodesSynced, hubconfig.Config.Ca, state, nodeID, hubconfig.Config.DomainCertificateSyncNodeKeyPins[nodeID])
		}
		routeLimit, perSecond, burst := modules.CloudHub.DomainCertificateSyncMaxRoutes, modules.CloudHub.DomainCertificateSyncMessagesPerSecond, modules.CloudHub.DomainCertificateSyncBurst
		if routeLimit == 0 {
			routeLimit = 10000
		}
		if perSecond == 0 {
			perSecond = 1000
		}
		if burst == 0 {
			burst = 100
		}
		monitor.DomainCertificateCatalogHealthy.Set(0)
		certificateSync = certsync.New(namespace, client.GetKubeClient(), secrets,
			certsync.WithSourceNamespaces(modules.CloudHub.DomainCertificateSyncSourceNamespaces),
			certsync.WithRouteLimit(routeLimit), certsync.WithStatusReporter(func(healthy bool) {
				if healthy {
					monitor.DomainCertificateCatalogHealthy.Set(1)
				} else {
					monitor.DomainCertificateCatalogHealthy.Set(0)
				}
			}))
		// Bound the per-CloudCore load when many edges reconnect together.
		// Keep a portion of the configured budget for revocations, so other
		// sessions' reconnect replays cannot take those reservations.
		if burst > 1 {
			revokeBurst := burst / 10
			if revokeBurst == 0 {
				revokeBurst = 1
			}
			revokeRate := rate.Limit(perSecond) / 10
			certificateRevokeRate = rate.NewLimiter(revokeRate, revokeBurst)
			certificateRate = rate.NewLimiter(rate.Limit(perSecond)-revokeRate, burst-revokeBurst)
		} else {
			certificateRate = rate.NewLimiter(rate.Limit(perSecond), burst)
		}
		// Background repair uses at most 5% of the steady-state replica budget.
		certificateRepairRate = rate.NewLimiter(rate.Limit(perSecond)/20, 1)
	}
	var legacy *session.LegacyBroadcastConfig
	monitor.LegacyCertificateJournalHealthy.Set(-1)
	monitor.LegacyCertificateJournalQuotaBlocked.Set(0)
	monitor.LegacyCertificateJournalRoutes.Set(0)
	if jns := modules.CloudHub.LegacyBroadcastCertificateJournalNamespace; jns != "" && modules.CloudHub.Enable {
		core := informers.GetInformersManager().GetKubeInformerFactory().Core().V1()
		nodes := core.Nodes()
		lister, synced := nodes.Lister(), nodes.Informer().HasSynced
		legacy = &session.LegacyBroadcastConfig{
			Journal: certsync.NewLegacyBroadcastJournal(jns, modules.CloudHub.ObjectSyncNamespace, modules.CloudHub.LegacyBroadcastCertificateJournalMaxRoutes, client.GetKubeClient(), core.Secrets(), func(status certsync.LegacyBroadcastJournalStatus) {
				monitor.LegacyCertificateJournalHealthy.Set(boolGauge(status.Healthy))
				monitor.LegacyCertificateJournalQuotaBlocked.Set(boolGauge(status.QuotaBlocked))
				monitor.LegacyCertificateJournalRoutes.Set(float64(status.Routes))
			}),
			Revocations: rate.NewLimiter(100, 20),
			Eligible: func(node string) bool {
				if !synced() {
					return false
				}
				n, err := lister.Get(node)
				if err != nil || n.DeletionTimestamp != nil {
					return false
				}
				if _, edge := n.Labels[constants.EdgeNodeLabel]; !edge {
					return false
				}
				for _, condition := range n.Status.Conditions {
					if condition.Type == corev1.NodeReady {
						return condition.Status == corev1.ConditionTrue
					}
				}
				return false
			},
		}
	}
	var enqueueNodeConnection func(nodeconnection.Event)
	if nodeConnections != nil {
		enqueueNodeConnection = nodeConnections.Add
	}
	var podReadiness *podReadinessResync
	if modules.CloudHub.Enable && modules.CloudHub.ObjectSyncOnDemand && modules.EdgeController.Enable {
		core := informers.GetInformersManager().GetKubeInformerFactory().Core().V1()
		poolFor := func(node string) *common.NodeMessagePool {
			s, connected := sessionManager.GetSession(node)
			if !connected || !sessionManager.IsCloudSelf(s.GetNodeConnectedCloudID()) {
				return nil
			}
			return s.GetNodeMessagePool()
		}
		var err error
		podReadiness, err = newPodReadinessResync(core.Pods(), core.Nodes(), modules.CloudHub.ObjectSyncNamespace, poolFor)
		if err != nil {
			klog.ErrorS(err, "Unable to initialize Pod readiness replay")
		} else {
			if raw := modules.CloudHub.TerminatingPodReplayNodeSelector; raw != "" {
				podReadiness.termination, err = newPodTerminationResync(podReadiness, client.GetKubeClient().CoreV1().Pods(modules.CloudHub.ObjectSyncNamespace), raw)
				if err != nil {
					klog.ErrorS(err, "Unable to initialize terminating Pod replay")
				} else if err := podReadiness.indexTerminatingPods(); err != nil {
					klog.ErrorS(err, "Unable to index terminating Pods for periodic replay and metrics")
					podReadiness.termination = nil
				}
			}
			forward := enqueueNodeConnection
			enqueueNodeConnection = func(event nodeconnection.Event) {
				if forward != nil {
					forward(event)
				}
				if event.Message.GetOperation() == commonconstants.NodeConnectOperation {
					podReadiness.enqueue(event.NodeID)
				}
			}
		}
	}
	messageHandler := handler.NewMessageHandler(
		int(hubconfig.Config.KeepaliveInterval),
		sessionManager, client.GetCRDClient(), messageDispatcher, certificateSync, certificateRate, certificateRepairRate, certificateRevokeRate, access, enqueueNodeConnection, legacy)

	ch := &cloudHub{
		enable:               modules.CloudHub.Enable,
		dispatcher:           messageDispatcher,
		messageHandler:       messageHandler,
		certificateSync:      certificateSync,
		podReadiness:         podReadiness,
		informersSyncedFuncs: checkpointSynced,
	}

	if legacy != nil {
		ch.legacyJournal = legacy.Journal
	}

	// The certificate stream stays idle until its own first valid plan. Catalog
	// failures must not block admission or the regular CloudHub queues.
	return ch
}

func Register(modules *v1alpha1.Modules, nodeConnections *nodeconnection.Queue, objectSyncInformer syncinformers.ObjectSyncInformer) {
	hubconfig.InitConfigure(modules.CloudHub, modules.CloudIdentity.ID)
	core.Register(newCloudHub(modules, nodeConnections, objectSyncInformer))
}

func (ch *cloudHub) Name() string {
	return modules.CloudHubModuleName
}

func (ch *cloudHub) Group() string {
	return modules.CloudHubModuleGroup
}

// Enable indicates whether enable this module
func (ch *cloudHub) Enable() bool {
	return ch.enable
}

func (ch *cloudHub) Start() {
	if ch.podReadiness != nil {
		go ch.podReadiness.run(beehiveContext.GetContext())
	}
	if ch.legacyJournal != nil {
		go ch.legacyJournal.Run(beehiveContext.GetContext())
	}
	if ch.certificateSync != nil {
		go ch.certificateSync.Run(beehiveContext.GetContext())
	}
	if len(ch.informersSyncedFuncs) != 0 && !cache.WaitForCacheSync(beehiveContext.Done(), ch.informersSyncedFuncs...) {
		klog.Errorf("unable to initialize CloudHub sync caches")
		os.Exit(1)
	}

	// start dispatch message from the cloud to edge node
	go ch.dispatcher.DispatchDownstream()

	// check whether the certificates exist in the local directory,
	// and then check whether certificates exist in the secret, generate if they don't exist
	if err := httpserver.PrepareAllCerts(); err != nil {
		klog.Exit(err)
	}
	// TODO: Will improve in the future
	DoneTLSTunnelCerts <- true
	close(DoneTLSTunnelCerts)

	// generate Token
	if err := httpserver.GenerateToken(); err != nil {
		klog.Exit(err)
	}

	// HttpServer mainly used to issue certificates for the edge
	go httpserver.StartHTTPServer()

	servers.StartCloudHub(ch.messageHandler)

	if hubconfig.Config.UnixSocket.Enable {
		// The uds server is only used to communicate with csi driver from kubeedge on cloud.
		// It is not used to communicate between cloud and edge.
		go udsserver.StartServer(hubconfig.Config.UnixSocket.Address)
	}
}
