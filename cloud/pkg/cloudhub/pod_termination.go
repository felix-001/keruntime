package cloudhub

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	typedcore "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/session"
)

// Share the node index, worker and rate budget with readiness, but never
// infer termination from readiness or change a Pod's grace period.
type terminationNode string

type podTerminationResync struct {
	owner    *podReadinessResync
	pods     typedcore.PodInterface
	selector labels.Selector
}

func newPodTerminationResync(owner *podReadinessResync, pods typedcore.PodInterface, raw string) (*podTerminationResync, error) {
	selector, err := labels.Parse(raw)
	if err != nil || selector.Empty() {
		return nil, fmt.Errorf("invalid or empty terminating Pod replay selector %q", raw)
	}
	return &podTerminationResync{owner: owner, pods: pods, selector: selector}, nil
}

func (c *podTerminationResync) pool(node string) *common.NodeMessagePool {
	n, err := c.owner.nodes.Get(node)
	if err != nil || !readyEdgeNode(n) || !c.selector.Matches(labels.Set(n.Labels)) {
		return nil
	}
	return c.owner.poolFor(node)
}

func (c *podTerminationResync) replay(ctx context.Context, node string) {
	pool := c.pool(node)
	if pool == nil {
		return
	}
	items, err := c.owner.pods.GetIndexer().ByIndex(readinessPodsByNode, node)
	if err != nil {
		klog.ErrorS(err, "Look up terminating Pods", "node", node)
		return
	}
	for _, item := range items {
		pod := item.(*corev1.Pod)
		if pod.DeletionTimestamp == nil || pod.UID == "" {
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
