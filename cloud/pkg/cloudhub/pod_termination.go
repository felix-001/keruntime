package cloudhub

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/wait"
	typedcore "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/session"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/monitor"
	"github.com/kubeedge/kubeedge/cloud/pkg/edgecontroller/constants"
)

// Share the node index, worker and rate budget with readiness, but never
// infer termination from readiness or change a Pod's grace period.
type terminationNode string

type podTerminationResync struct {
	owner    *podReadinessResync
	pods     typedcore.PodInterface
	selector labels.Selector
	interval time.Duration
	cursor   int
}

func newPodTerminationResync(owner *podReadinessResync, pods typedcore.PodInterface, raw string) (*podTerminationResync, error) {
	selector, err := labels.Parse(raw)
	if err != nil || selector.Empty() {
		return nil, fmt.Errorf("invalid or empty terminating Pod replay selector %q", raw)
	}
	interval := 5 * time.Minute
	if value := strings.TrimSpace(os.Getenv("CLOUDHUB_TERMINATION_REPLAY_INTERVAL")); value != "" {
		parsed, parseErr := time.ParseDuration(value)
		if parseErr != nil || (parsed < time.Minute && parsed != 0) || parsed > 24*time.Hour {
			klog.Warningf("Invalid termination replay interval %q; using default", value)
		} else {
			interval = parsed
		}
	}
	return &podTerminationResync{owner: owner, pods: pods, selector: selector, interval: interval}, nil
}

func (owner *podReadinessResync) indexTerminatingPods() error {
	return owner.pods.AddIndexers(cache.Indexers{terminationIndex: func(obj interface{}) ([]string, error) {
		pod := obj.(*corev1.Pod)
		if pod.Namespace != owner.namespace || pod.Spec.NodeName == "" || pod.UID == "" || pod.DeletionTimestamp == nil {
			return nil, nil
		}
		return []string{pod.Spec.NodeName}, nil
	}})
}

const terminationIndex = "terminatingPodsByNode"

var terminationState = prometheus.NewDesc("KeRuntime_CloudHub_terminating_pod_online", "Ready with a local session for a selected terminating Pod", []string{"pod_namespace", "pod_name", "uid", "edge_node"}, nil)
var terminationDeadline = prometheus.NewDesc("KeRuntime_CloudHub_terminating_pod_deadline_seconds", "Deletion deadline including grace", []string{"pod_namespace", "pod_name", "uid", "edge_node"}, nil)

func (controller *podTerminationResync) Describe(out chan<- *prometheus.Desc) {
	out <- terminationState
	out <- terminationDeadline
}

func (controller *podTerminationResync) Collect(out chan<- prometheus.Metric) {
	index := controller.owner.pods.GetIndexer()
	for _, name := range index.ListIndexFuncValues(terminationIndex) {
		node, err := controller.owner.nodes.Get(name)
		if err != nil || !controller.selector.Matches(labels.Set(node.Labels)) {
			continue
		}
		if _, edge := node.Labels[constants.EdgeNodeLabel]; !edge {
			continue
		}
		online := 0.0
		if controller.pool(name) != nil {
			online = 1
		}
		items, _ := index.ByIndex(terminationIndex, name)
		for _, item := range items {
			pod := item.(*corev1.Pod)
			values := []string{pod.Namespace, pod.Name, string(pod.UID), name}
			out <- prometheus.MustNewConstMetric(terminationState, prometheus.GaugeValue, online, values...)
			out <- prometheus.MustNewConstMetric(terminationDeadline, prometheus.GaugeValue, float64(pod.DeletionTimestamp.Unix()), values...)
		}
	}
}

func (controller *podTerminationResync) run(ctx context.Context) {
	if err := monitor.RegisterPushCollector(controller); err != nil {
		klog.ErrorS(err, "Register termination metrics")
	} else {
		defer monitor.UnregisterPushCollector(controller)
	}
	if controller.interval == 0 {
		<-ctx.Done()
		return
	}
	timer := time.NewTimer(wait.Jitter(controller.interval, 0.2))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			controller.schedule()
			timer.Reset(wait.Jitter(controller.interval, 0.2))
		}
	}
}

func (c *podTerminationResync) pool(node string) *common.NodeMessagePool {
	n, err := c.owner.nodes.Get(node)
	if err != nil || !readyEdgeNode(n) || !c.selector.Matches(labels.Set(n.Labels)) {
		return nil
	}
	return c.owner.poolFor(node)
}

func (c *podTerminationResync) schedule() {
	nodes := c.owner.pods.GetIndexer().ListIndexFuncValues(terminationIndex)
	if len(nodes) == 0 {
		c.cursor = 0
		return
	}
	if c.cursor >= len(nodes) {
		c.cursor = 0
	}
	const maxNodesPerSchedule = 100
	count := len(nodes)
	if count > maxNodesPerSchedule {
		count = maxNodesPerSchedule
	}
	for i := 0; i < count; i++ {
		node := nodes[(c.cursor+i)%len(nodes)]
		if c.pool(node) != nil {
			c.owner.queue.Add(terminationNode(node))
		}
	}
	c.cursor = (c.cursor + count) % len(nodes)
}

func (c *podTerminationResync) replay(ctx context.Context, node string) {
	pool := c.pool(node)
	if pool == nil {
		return
	}
	items, err := c.owner.pods.GetIndexer().ByIndex(terminationIndex, node)
	if err != nil {
		klog.ErrorS(err, "Look up terminating Pods", "node", node)
		return
	}
	const maxPodsPerReplay = 100
	for i, item := range items {
		if i >= maxPodsPerReplay {
			return
		}
		pod := item.(*corev1.Pod)
		if pod.UID == "" {
			continue
		}
		if c.owner.budget.Wait(ctx) != nil || c.pool(node) != pool {
			return
		}
		pool.AckMessageQueue.Add(session.PodTerminationReplay{
			Source: c, Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID,
		})
	}
}

// A cached snapshot can outlive the Pod. Require a consistent point GET
// on every attempt, including after a lost ACK. Never use a name-only delete.
func (c *podTerminationResync) TerminatingPod(ctx context.Context, node string, pool *common.NodeMessagePool, r session.PodTerminationReplay) (*corev1.Pod, error) {
	if r.Namespace != c.owner.namespace || r.UID == "" || pool == nil || c.pool(node) != pool {
		return nil, nil
	}
	pod, err := c.pods.Get(ctx, r.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !r.Matches(node, pod) || c.pool(node) != pool {
		return nil, nil
	}
	return pod, nil
}
