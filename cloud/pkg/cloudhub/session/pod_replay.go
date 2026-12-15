package session

import (
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/checkpoint"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/messagelayer"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/monitor"
	"github.com/kubeedge/kubeedge/cloud/pkg/edgecontroller/constants"
)

// Bound how long a repair can wait in front of ordinary workload events.
// Each retry re-enters the tail of the same ordered queue.
const (
	podReplayLookupTimeout = 500 * time.Millisecond
	podReplayACKTimeout    = 500 * time.Millisecond
)

func (ns *NodeSession) retryPodReplay(r interface{}, result string) (bool, error) {
	q := ns.nodeMessagePool.AckMessageQueue
	if ns.ctx.Err() == nil && q.NumRequeues(r) < 2 {
		q.AddRateLimited(r)
	} else {
		q.Forget(r)
		monitor.ObjectSyncDeliveryEvents.WithLabelValues(result).Inc()
	}
	return false, nil
}

// Both repairs use an independent queue key, the same ordered sender and
// the same version floor. Neither advances or deletes an ObjectSync.
func (ns *NodeSession) sendPodSnapshot(r interface{}, pod *corev1.Pod, version uint64, prefix string) (bool, error) {
	q := ns.nodeMessagePool.AckMessageQueue
	// The normal UID slot may already contain a more recent workload or
	// a delete which takes priority over the Pod snapshot.
	if pending, err := ns.nodeMessagePool.GetAckMessage(string(pod.UID)); err == nil {
		queued, err := checkpoint.ParseVersion(pending.GetResourceVersion())
		if err != nil || queued > version || pending.GetOperation() == model.DeleteOperation {
			q.Forget(r)
			return false, nil
		}
	}
	resource, err := messagelayer.BuildResource(ns.nodeID, pod.Namespace, model.ResourceTypePod, pod.Name)
	if err != nil {
		q.Forget(r)
		return false, err
	}
	// Typed GETs and informer objects can lack TypeMeta. EdgeCore's meta_v2
	// decoder requires a GVK even when the ordinary Pod store accepts the body.
	// Copy only the envelope so we never mutate a shared informer object.
	wirePod := *pod
	wirePod.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Pod"))
	msg := model.NewMessage("").SetResourceVersion(pod.ResourceVersion).
		BuildRouter(modules.EdgeControllerModuleName, constants.GroupResource, resource, model.UpdateOperation).FillBody(&wirePod)
	common.TrimMessage(msg)
	// Requeue separately on timeout so normal workload messages can progress.
	err = ns.writeWithAckTimeout(msg, nil, nil, 1, podReplayACKTimeout)
	if _, terminating := r.(PodTerminationReplay); terminating {
		klog.InfoS("Terminating Pod replay", "node", ns.nodeID, "namespace", pod.Namespace,
			"pod", pod.Name, "uid", pod.UID, "rv", pod.ResourceVersion, "attempt", q.NumRequeues(r)+1,
			"acknowledged", err == nil)
	}
	// A lost ACK can still mean the edge applied this full Pod. Fence both
	// queued and late ordinary deliveries before the worker takes another key.
	if err == nil || errors.Is(err, ErrWaitTimeout) {
		if ns.podReplayFloor == nil {
			ns.podReplayFloor = make(map[string]uint64)
		}
		ns.podReplayFloor[string(pod.UID)] = version
	}
	if errors.Is(err, ErrWaitTimeout) {
		return ns.retryPodReplay(r, prefix+"_ack_timeout")
	}
	q.Forget(r)
	if err != nil {
		if ns.ctx.Err() == nil {
			ns.SetTerminateErr(TransportErr)
		}
		return true, err
	}
	monitor.ObjectSyncDeliveryEvents.WithLabelValues(prefix + "_ack").Inc()
	return false, nil
}
