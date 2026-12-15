package session

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/checkpoint"
)

// PodReadinessReplay is an in-process ACK queue key. Source is a pointer to
// the owning controller. Work for one UID coalesces within this session.
type PodReadinessReplay struct {
	Source interface {
		ReadinessPod(node string, replay PodReadinessReplay) *corev1.Pod
	}
	Namespace, Name string
	UID             types.UID
}

func (ns *NodeSession) sendPodReadinessReplay(r PodReadinessReplay) (bool, error) {
	q := ns.nodeMessagePool.AckMessageQueue
	if ns.checkpointStore == nil || r.Source.ReadinessPod(ns.nodeID, r) == nil {
		q.Forget(r)
		return false, nil
	}
	// A prior ACK for the same version is not evidence that the edge has
	// reconciled its local status. A newer ACK, however, fences stale data.
	key := checkpoint.Key{Namespace: r.Namespace, Name: checkpoint.Name(ns.nodeID, string(r.UID))}
	ctx, cancel := context.WithTimeout(ns.ctx, podReplayLookupTimeout)
	rec, err := ns.checkpointStore.Lookup(ctx, key)
	cancel()
	if err != nil {
		return ns.retryPodReplay(r, "pod_readiness_replay_checkpoint_unavailable")
	}
	pod := r.Source.ReadinessPod(ns.nodeID, r)
	if pod == nil {
		q.Forget(r)
		return false, nil
	}
	version, err := checkpoint.ParseVersion(pod.ResourceVersion)
	confirmed, parseErr := checkpoint.ParseVersion(rec.Confirmed)
	if err != nil || version == 0 || (rec.Confirmed != "" && parseErr != nil) || version < confirmed || version < ns.podReplayFloor[string(r.UID)] {
		q.Forget(r)
		return false, nil
	}
	return ns.sendPodSnapshot(r, pod, version, "pod_readiness_replay")
}
