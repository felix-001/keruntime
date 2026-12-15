package session

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/checkpoint"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/monitor"
)

// PodTerminationReplay is keyed separately from ordinary workload delivery
// and readiness repair. Source is the owning controller pointer.
type PodTerminationReplay struct {
	Source interface {
		TerminatingPod(context.Context, string, *common.NodeMessagePool, PodTerminationReplay) (*corev1.Pod, error)
	}
	Namespace, Name string
	UID             types.UID
}

// Matches requires the same deleting Pod on the same edge node.
func (r PodTerminationReplay) Matches(node string, pod *corev1.Pod) bool {
	return pod != nil && r.UID != "" && pod.UID == r.UID && pod.Namespace == r.Namespace &&
		pod.Name == r.Name && pod.Spec.NodeName == node && pod.DeletionTimestamp != nil
}

func (ns *NodeSession) sendPodTerminationReplay(r PodTerminationReplay) (bool, error) {
	q := ns.nodeMessagePool.AckMessageQueue
	if ns.checkpointStore == nil || ns.ctx.Err() != nil {
		q.Forget(r)
		return false, nil
	}
	// The live Pod, not a checkpoint, authorizes the update. An offline
	// Pod may never have acquired a checkpoint at all.
	ctx, cancel := context.WithTimeout(ns.ctx, podReplayLookupTimeout)
	pod, err := r.Source.TerminatingPod(ctx, ns.nodeID, ns.nodeMessagePool, r)
	cancel()
	if err != nil {
		if q.NumRequeues(r) >= 2 && ns.ctx.Err() == nil {
			klog.ErrorS(err, "Cannot verify terminating Pod for replay", "node", ns.nodeID, "namespace", r.Namespace, "pod", r.Name, "uid", r.UID)
		}
		return ns.retryPodReplay(r, "pod_termination_replay_lookup_failed")
	}
	if !r.Matches(ns.nodeID, pod) {
		q.Forget(r)
		monitor.ObjectSyncDeliveryEvents.WithLabelValues("pod_termination_replay_skipped").Inc()
		return false, nil
	}
	version, err := checkpoint.ParseVersion(pod.ResourceVersion)
	if err != nil || version == 0 || version < ns.podReplayFloor[string(r.UID)] {
		q.Forget(r)
		return false, nil
	}
	return ns.sendPodSnapshot(r, pod, version, "pod_termination_replay")
}
