package cloudhub

import (
	"context"
	"fmt"

	"golang.org/x/time/rate"
	corev1 "k8s.io/api/core/v1"
	v1informers "k8s.io/client-go/informers/core/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/session"
	"github.com/kubeedge/kubeedge/cloud/pkg/edgecontroller/constants"
)

const readinessPodsByNode = "cloudhubReadinessPodsByNode"

// podReadinessResync replays cloud snapshots after a connection or Ready
// transition. EdgeCore remains the source of truth for workload readiness.
type podReadinessResync struct {
	pods        cache.SharedIndexInformer
	nodes       corelisters.NodeLister
	nodeSync    cache.InformerSynced
	queue       workqueue.Interface
	budget      *rate.Limiter
	poolFor     func(string) *common.NodeMessagePool
	namespace   string
	termination *podTerminationResync
}

func newPodReadinessResync(pods v1informers.PodInformer, nodes v1informers.NodeInformer, namespace string,
	poolFor func(string) *common.NodeMessagePool) (*podReadinessResync, error) {
	podInformer := pods.Informer()
	if err := podInformer.AddIndexers(cache.Indexers{
		readinessPodsByNode: func(obj interface{}) ([]string, error) {
			pod := obj.(*corev1.Pod)
			if pod.Namespace != namespace || pod.Spec.NodeName == "" {
				return nil, nil
			}
			return []string{pod.Spec.NodeName}, nil
		},
	}); err != nil {
		return nil, fmt.Errorf("index Pod readiness snapshots by node: %w", err)
	}
	c := &podReadinessResync{
		pods: podInformer, nodes: nodes.Lister(), nodeSync: nodes.Informer().HasSynced,
		queue: workqueue.NewNamed("pod-readiness-resync"), budget: rate.NewLimiter(25, 5),
		poolFor: poolFor, namespace: namespace,
	}
	podInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{UpdateFunc: func(oldObj, newObj interface{}) {
		old, pod := oldObj.(*corev1.Pod), newObj.(*corev1.Pod)
		if c.needsResync(pod) && (old.UID != pod.UID || !c.needsResync(old)) {
			c.enqueueReadiness(pod.Spec.NodeName)
		}
	}})
	nodes.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			node := obj.(*corev1.Node)
			if readyEdgeNode(node) {
				c.enqueue(node.Name)
			}
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			old, node := oldObj.(*corev1.Node), newObj.(*corev1.Node)
			if readyEdgeNode(node) && (old.UID != node.UID || !readyEdgeNode(old)) {
				c.enqueue(node.Name)
			}
		},
	})
	return c, nil
}

func readyEdgeNode(node *corev1.Node) bool {
	if node == nil || node.DeletionTimestamp != nil {
		return false
	}
	if _, edge := node.Labels[constants.EdgeNodeLabel]; !edge {
		return false
	}
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (c *podReadinessResync) needsResync(pod *corev1.Pod) bool {
	if pod.Namespace != c.namespace || pod.Spec.NodeName == "" || pod.UID == "" ||
		pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return false
	}
	var ready, containersReady corev1.ConditionStatus
	for _, cond := range pod.Status.Conditions {
		switch cond.Type {
		case corev1.PodReady:
			ready = cond.Status
		case corev1.ContainersReady:
			containersReady = cond.Status
		}
	}
	if ready != corev1.ConditionFalse || containersReady != corev1.ConditionTrue {
		return false
	}
	for _, gate := range pod.Spec.ReadinessGates {
		satisfied := false
		for _, cond := range pod.Status.Conditions {
			if cond.Type == gate.ConditionType {
				satisfied = cond.Status == corev1.ConditionTrue
				break
			}
		}
		if !satisfied {
			return false
		}
	}
	return true
}

// Only session and Node Ready events schedule termination replay. An
// unrelated readiness change on a sibling Pod must not trigger termination.
func (c *podReadinessResync) enqueue(node string) {
	c.enqueueReadiness(node)
	if c.termination != nil && c.poolFor(node) != nil {
		c.queue.Add(terminationNode(node))
	}
}

func (c *podReadinessResync) enqueueReadiness(node string) {
	if c.poolFor(node) != nil {
		c.queue.Add(node)
	}
}

func (c *podReadinessResync) run(ctx context.Context) {
	go func() {
		<-ctx.Done()
		c.queue.ShutDown()
	}()
	if !cache.WaitForCacheSync(ctx.Done(), c.pods.HasSynced, c.nodeSync) {
		return
	}
	for ctx.Err() == nil {
		item, quit := c.queue.Get()
		if quit {
			return
		}
		switch node := item.(type) {
		case terminationNode:
			c.termination.replay(ctx, string(node))
		case string:
			c.replay(ctx, node)
		}
		c.queue.Done(item)
	}
}

func (c *podReadinessResync) eligibleNode(name string) bool {
	if c.poolFor(name) == nil {
		return false
	}
	node, err := c.nodes.Get(name)
	return err == nil && readyEdgeNode(node)
}

func (c *podReadinessResync) replay(ctx context.Context, node string) {
	if !c.eligibleNode(node) {
		return
	}
	pods, err := c.pods.GetIndexer().ByIndex(readinessPodsByNode, node)
	if err != nil {
		klog.ErrorS(err, "Look up Pod readiness snapshots", "node", node)
		return
	}
	for _, obj := range pods {
		pod := obj.(*corev1.Pod)
		if !c.needsResync(pod) {
			continue
		}
		if c.budget.Wait(ctx) != nil || !c.eligibleNode(node) {
			return
		}
		if pool := c.poolFor(node); pool != nil {
			// Use a distinct work item on the same serialized sender. A repair
			// can never replace a deployment or deletion in the normal UID slot.
			pool.AckMessageQueue.Add(session.PodReadinessReplay{
				Source: c, Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID,
			})
		}
	}
}

// ReadinessPod rechecks the latest informer state after queueing and on
// every retry. Never allow a stale request to target a same-name replacement.
func (c *podReadinessResync) ReadinessPod(node string, replay session.PodReadinessReplay) *corev1.Pod {
	if !c.eligibleNode(node) {
		return nil
	}
	obj, found, err := c.pods.GetIndexer().GetByKey(replay.Namespace + "/" + replay.Name)
	if err != nil || !found {
		return nil
	}
	pod := obj.(*corev1.Pod)
	if pod.UID != replay.UID || pod.Spec.NodeName != node || !c.needsResync(pod) {
		return nil
	}
	return pod
}
