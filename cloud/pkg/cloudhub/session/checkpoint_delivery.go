package session

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/klog/v2"

	beehivemodel "github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/checkpoint"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/messagelayer"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/monitor"
	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/pkg/metaserver/util"
)

const (
	checkpointPrepareBudget   = 8 * time.Second
	checkpointPrepareRetries  = 2
	checkpointACKBudget       = 10 * time.Second
	checkpointACKAttempts     = 3
	checkpointACKCapacity     = 32
	checkpointDeleteCapacity  = 32
	checkpointDeleteWait      = 30 * time.Second
	checkpointPrepareWindow   = 30 * time.Second
	checkpointPrepareCapacity = 256
)

var (
	errCheckpointRequeued = errors.New("checkpoint preparation requeued")
	errCheckpointScope    = errors.New("checkpoint outside canary scope")
)

type preparationRetry struct {
	id       string
	expires  time.Time
	failures int
}

type onDemandAck struct {
	key      checkpoint.Key
	record   checkpoint.Record
	version  string
	deleted  bool
	attempts int
}

// WithCheckpointStore is called before the session is started.
func (ns *NodeSession) WithCheckpointStore(store *checkpoint.Store) {
	ns.checkpointStore = store
	if store != nil {
		ns.checkpointACKs = make(chan onDemandAck, checkpointACKCapacity)
		ns.checkpointDeletes = make(chan onDemandAck, checkpointDeleteCapacity)
		ns.checkpointRetries = make(map[string]preparationRetry)
	}
}

func (ns *NodeSession) checkpointReference(msg *beehivemodel.Message) (checkpoint.Reference, error) {
	nsName, err := messagelayer.GetNamespace(*msg)
	if err != nil {
		return checkpoint.Reference{}, err
	}
	uid, err := common.GetMessageUID(*msg)
	if err != nil || uid == "" {
		return checkpoint.Reference{}, fmt.Errorf("reliable message lacks a source UID")
	}
	var ref checkpoint.Reference
	if nsName != v2.NullNamespace {
		ref.Namespace = nsName
	}
	ref.Name = checkpoint.Name(ns.nodeID, uid)
	if !ns.checkpointStore.Allows(ref.Key) {
		return checkpoint.Reference{}, fmt.Errorf("%w: namespace %q", errCheckpointScope, ref.Namespace)
	}
	if msg.GetOperation() == beehivemodel.DeleteOperation {
		return ref, nil
	}
	ref.ObjectName, err = messagelayer.GetResourceName(*msg)
	if err != nil {
		return checkpoint.Reference{}, err
	}
	ref.Kind = util.GetMessageResourceType(msg)
	ref.APIVersion = util.GetMessageAPIVersion(msg)
	// Some legacy responses carry typed built-in objects without TypeMeta.
	if ref.Kind == "" || ref.APIVersion == "" {
		if obj, ok := msg.Content.(runtime.Object); ok {
			gvks, _, _ := scheme.Scheme.ObjectKinds(obj)
			if len(gvks) == 1 && gvks[0].Version != runtime.APIVersionInternal {
				ref.Kind = gvks[0].Kind
				ref.APIVersion = gvks[0].GroupVersion().String()
			}
		}
	}
	if ref.Kind == "" || ref.APIVersion == "" {
		return checkpoint.Reference{}, fmt.Errorf("reliable message lacks a checkpoint kind or API version")
	}
	return ref, nil
}

func (ns *NodeSession) sendOnDemandAckMessage(copyMsg, msg *beehivemodel.Message, key string) error {
	deleted := msg.GetOperation() == beehivemodel.DeleteOperation
	// A replay may outrun a queued or delayed normal update. Check before
	// Prepare and every untracked fallback, including force-inserts.
	if floor := ns.podReplayFloor[key]; floor != 0 &&
		(msg.GetOperation() == beehivemodel.UpdateOperation || msg.GetOperation() == beehivemodel.InsertOperation) {
		if kind, _ := messagelayer.GetResourceType(*msg); kind == beehivemodel.ResourceTypePod {
			rv, err := checkpoint.ParseVersion(msg.GetResourceVersion())
			if err != nil {
				// Opaque versions follow the existing untracked delivery path.
				monitor.ObjectSyncDeliveryEvents.WithLabelValues("pod_replay_floor_uncomparable").Inc()
			} else if rv < floor {
				monitor.ObjectSyncDeliveryEvents.WithLabelValues("pod_replay_floor_dropped").Inc()
				delete(ns.checkpointRetries, key)
				ns.nodeMessagePool.DropAckMessageIfCurrent(key, msg)
				return nil
			}
		}
	}
	ref, err := ns.checkpointReference(msg)
	if err != nil {
		// Never turn a delete without a source UID into a name-only operation.
		// In particular the orphan-Pod producer must report the old Pod's UID.
		if errors.Is(err, errCheckpointScope) {
			monitor.ObjectSyncDeliveryEvents.WithLabelValues("scope_rejected").Inc()
			klog.Warningf("rejecting reliable message %s for node %s: %v", msg.GetID(), ns.nodeID, err)
			return nil
		}
		if uid, _ := common.GetMessageUID(*msg); deleted && uid == "" {
			monitor.ObjectSyncDeliveryEvents.WithLabelValues("unsafe_delete_rejected").Inc()
			klog.Warningf("rejecting delete without UID for node %s, message %s", ns.nodeID, msg.GetID())
			return nil
		}
		return ns.sendUntracked(copyMsg, msg, key, "untracked_metadata", err)
	}
	var version uint64
	if !deleted {
		version, err = checkpoint.ParseVersion(msg.GetResourceVersion())
		if err != nil {
			return ns.sendUntracked(copyMsg, msg, key, "untracked_metadata", fmt.Errorf("non-numeric source version"))
		}
	}

	if !deleted {
		if handled, err := ns.sendJournaledLegacyBroadcast(copyMsg, msg, key, ref); handled {
			delete(ns.checkpointRetries, key)
			return err
		}
	}

	retry := ns.checkpointRetries[key]
	if retry.id != msg.GetID() {
		retry = preparationRetry{id: msg.GetID(), expires: time.Now().Add(nextCheckpointPrepareWindow())}
	}
	if !time.Now().Before(retry.expires) {
		delete(ns.checkpointRetries, key)
		return ns.sendUntracked(copyMsg, msg, key, "untracked_prepare_expired", context.DeadlineExceeded)
	}
	budget := checkpointPrepareBudget
	if remaining := time.Until(retry.expires); remaining < budget {
		budget = remaining
	}
	ctx, cancel := context.WithTimeout(ns.ctx, budget)
	var record checkpoint.Record
	if deleted {
		record, err = ns.checkpointStore.Lookup(ctx, ref.Key)
	} else {
		record, err = ns.checkpointStore.Prepare(ctx, ref)
	}
	cancel()
	if err != nil {
		if ns.ctx.Err() != nil {
			return ns.ctx.Err()
		}
		if checkpoint.Permanent(err) {
			delete(ns.checkpointRetries, key)
			return ns.sendUntracked(copyMsg, msg, key, "untracked_prepare_permanent", err)
		}
		if !checkpoint.AdmissionLimited(err) {
			retry.failures++
		}
		if retry.failures > checkpointPrepareRetries || !time.Now().Before(retry.expires) {
			delete(ns.checkpointRetries, key)
			return ns.sendUntracked(copyMsg, msg, key, "untracked_prepare_exhausted", err)
		}
		if _, exists := ns.checkpointRetries[key]; !exists && len(ns.checkpointRetries) >= checkpointPrepareCapacity {
			ns.clearExpiredCheckpointRetries(time.Now())
			if len(ns.checkpointRetries) >= checkpointPrepareCapacity {
				return ns.sendUntracked(copyMsg, msg, key, "untracked_prepare_queue_full", err)
			}
		}
		if ns.isCurrentMessage(key, msg) {
			ns.checkpointRetries[key] = retry
			// Separate preparation retries from transport attempts and spread
			// local admission retries during reconnect bursts.
			delay := 250*time.Millisecond + time.Duration(rand.Int63n(int64(250*time.Millisecond)))
			ns.nodeMessagePool.AckMessageQueue.AddAfter(key, delay)
			return errCheckpointRequeued
		}
		delete(ns.checkpointRetries, key)
		return nil
	}
	delete(ns.checkpointRetries, key)
	stamp, _ := common.GetMessageDeletionTimestamp(msg)
	if !deleted && stamp == nil && msg.GetOperation() != beehivemodel.InsertOperation &&
		msg.GetOperation() != beehivemodel.ResponseOperation {
		if confirmed, err := checkpoint.ParseVersion(record.Confirmed); err == nil && confirmed != 0 && version <= confirmed {
			return nil
		}
	}
	if !ns.isCurrentMessage(key, msg) {
		return nil
	}
	// Let short cleanup bursts drain, but do not let a full queue starve
	// edge deletions. Cloud producers stamp the message in milliseconds.
	// Using its age avoids restarting the budget on every retry. Zero or
	// future timestamps must not keep a delete waiting.
	if deleted && record.UID != "" && len(ns.checkpointDeletes) == cap(ns.checkpointDeletes) {
		age := time.Since(time.UnixMilli(msg.GetTimestamp()))
		if age >= 0 && age < checkpointDeleteWait {
			monitor.ObjectSyncDeliveryEvents.WithLabelValues("delete_persist_backpressure").Inc()
			delay := time.Second + time.Duration(rand.Int63n(int64(time.Second)))
			if remaining := checkpointDeleteWait - age; delay > remaining {
				delay = remaining
			}
			ns.nodeMessagePool.AckMessageQueue.AddAfter(key, delay)
			return errCheckpointRequeued
		}
	}
	if err = ns.writeWithAck(copyMsg, nil, 5); err != nil {
		return err
	}
	// A delete without a checkpoint only needs confirmation from the edge.
	if record.UID != "" {
		ack := onDemandAck{key: ref.Key, record: record, version: msg.GetResourceVersion(), deleted: deleted}
		if deleted {
			// The ACK worker is the sole producer. Space observed before
			// sending cannot be taken, and more may open during the wire ACK.
			select {
			case ns.checkpointDeletes <- ack:
			default:
				ns.deferCheckpointDelete(&ack, "delete_persist_backpressure_expired", errors.New("delete persistence queue full"))
			}
			return nil
		}
		select {
		case ns.checkpointACKs <- ack:
		default:
			ns.reportCheckpointFailure(&ack, "ack_persist_queue_full", errors.New("persistence queue full"))
		}
	}
	return nil
}

func nextCheckpointPrepareWindow() time.Duration {
	spread := checkpointPrepareWindow / 5
	return checkpointPrepareWindow - spread + time.Duration(rand.Int63n(int64(2*spread+1)))
}

func (ns *NodeSession) clearExpiredCheckpointRetries(now time.Time) {
	for key, retry := range ns.checkpointRetries {
		if !now.Before(retry.expires) {
			delete(ns.checkpointRetries, key)
		}
	}
}

func (ns *NodeSession) isCurrentMessage(key string, msg *beehivemodel.Message) bool {
	// The dispatcher can coalesce a newer message during an API request.
	// Workqueue.Done will make its key available again.
	current, err := ns.nodeMessagePool.GetAckMessage(key)
	return err == nil && current.GetID() == msg.GetID()
}

func (ns *NodeSession) sendUntracked(copyMsg, msg *beehivemodel.Message, key, reason string, err error) error {
	if !ns.isCurrentMessage(key, msg) {
		return nil
	}
	monitor.ObjectSyncDeliveryEvents.WithLabelValues(reason).Inc()
	klog.Warningf("sending reliable message %s to node %s without checkpoint (%s): %v", msg.GetID(), ns.nodeID, reason, err)
	return ns.writeWithAck(copyMsg, nil, 5)
}

func (ns *NodeSession) deferCheckpointDelete(p *onDemandAck, reason string, err error) {
	if ns.checkpointStore.DeferAcknowledgedDelete(p.key, p.record, p.version) {
		monitor.ObjectSyncDeliveryEvents.WithLabelValues(reason).Inc()
		return
	}
	ns.reportCheckpointFailure(p, reason, err)
}

func (ns *NodeSession) reportCheckpointFailure(p *onDemandAck, reason string, err error) {
	monitor.ObjectSyncDeliveryEvents.WithLabelValues(reason).Inc()
	if p.attempts == 0 {
		klog.Warningf("could not queue edge ACK persistence for node %s, checkpoint %s/%s (%s): %v",
			ns.nodeID, p.key.Namespace, p.key.Name, reason, err)
		return
	}
	klog.Warningf("could not persist edge ACK for node %s, checkpoint %s/%s after %d attempts (%s): %v",
		ns.nodeID, p.key.Namespace, p.key.Name, p.attempts, reason, err)
}

func (ns *NodeSession) persistCheckpointACKs() {
	for {
		select {
		case <-ns.ctx.Done():
			return
		case ack := <-ns.checkpointDeletes:
			ns.persistCheckpoint(ack)
		case ack := <-ns.checkpointACKs:
			ns.persistCheckpoint(ack)
		}
	}
}

func (ns *NodeSession) persistCheckpoint(p onDemandAck) {
	// Bound time spent processing this ACK, excluding queue residence.
	ctx, cancel := context.WithTimeout(ns.ctx, checkpointACKBudget)
	defer cancel()
	var err error
	for p.attempts < checkpointACKAttempts && ctx.Err() == nil {
		p.attempts++
		if p.deleted {
			err = ns.checkpointStore.Remove(ctx, p.key, p.record)
		} else {
			err = ns.checkpointStore.AcknowledgePrepared(ctx, p.key, p.record, p.version)
		}
		if err == nil || ns.ctx.Err() != nil {
			return
		}
		if checkpoint.Permanent(err) {
			ns.reportCheckpointFailure(&p, "ack_persist_permanent", err)
			return
		}
		if p.attempts == checkpointACKAttempts {
			break
		}
		timer := time.NewTimer((250 * time.Millisecond) << (p.attempts - 1))
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
	if ns.ctx.Err() == nil {
		if p.deleted {
			ns.deferCheckpointDelete(&p, "ack_persist_exhausted", err)
		} else {
			ns.reportCheckpointFailure(&p, "ack_persist_exhausted", err)
		}
	}
}
