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

package session

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	beehivemodel "github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/checkpoint"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/messagelayer"
	deviceconst "github.com/kubeedge/kubeedge/cloud/pkg/devicecontroller/constants"
	edgeconst "github.com/kubeedge/kubeedge/cloud/pkg/edgecontroller/constants"
	"github.com/kubeedge/kubeedge/cloud/pkg/synccontroller"
	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/pkg/apis/reliablesyncs/v1alpha1"
	reliableclient "github.com/kubeedge/kubeedge/pkg/client/clientset/versioned"
	"github.com/kubeedge/kubeedge/pkg/metaserver/util"
	"github.com/kubeedge/viaduct/pkg/conn"
)

var sendRetryInterval = 5 * time.Second

// session termination error type
const (
	NoErr = iota
	TransportErr
	NodeStopErr
	QueueShutdownErr
	CertificateExpiredErr
)

// ErrWaitTimeout is returned when the condition exited without success.
var ErrWaitTimeout = errors.New("timed out waiting for the condition")

// NodeSession is an abstraction of a node connection lifecycle.
type NodeSession struct {
	// nodeID is the identifier of the edge node and is unique in the cluster
	nodeID string

	// projectID is the project ID to which the edge node belongs
	projectID string

	// connection is the underlying net connection (websocket or QUIC)
	connection conn.Connection

	// keepaliveInterval is the interval in seconds that keepalive messages
	// are received from the peer.
	keepaliveInterval time.Duration

	// keepaliveChan defines a chan which will receive the keepalive message
	keepaliveChan chan struct{}

	// nodeMessagePool stores all the message that will send to an single edge node
	nodeMessagePool *common.NodeMessagePool

	// ackMessageCache records the mapping of message ID to its response channel
	ackMessageCache sync.Map

	// reliableClient the objectSync client for interacting with Kubernetes API servers
	reliableClient reliableclient.Interface

	// terminateErr records the error type of session termination
	terminateErr int32

	// stopOnce is used to mark that session Terminating can only be executed once
	stopOnce sync.Once

	// cloudID is the identifier of where the edge node connected cloud hub.
	cloudID string

	ctx        context.Context
	cancelFunc context.CancelFunc

	// certificateSync is set before this session starts, when explicitly enabled.
	certificateSync   *certificateStream
	legacyBroadcast   *LegacyBroadcastConfig
	legacySecretOrder *legacySecretWriteOrder

	// On-demand lookups and ACK persistence are owned by this session's
	// reliable worker. A single pending ACK prevents unbounded retry state.
	checkpointStore   *checkpoint.Store
	checkpointACKs    chan onDemandAck
	checkpointDeletes chan onDemandAck
	checkpointRetries map[string]preparationRetry

	// Only the session's single ACK worker accesses this map. Replays use
	// a separate queue key and do not advance the durable checkpoint.
	podReplayFloor map[string]uint64 // minimum allowed workload RV by Pod UID
}

func NewNodeSession(
	nodeID, projectID, cloudID string,
	connection conn.Connection,
	keepaliveInterval time.Duration,
	nodeMessagePool *common.NodeMessagePool,
	reliableClient reliableclient.Interface,
) *NodeSession {
	return newNodeSession(context.Background(), nodeID, projectID, cloudID, connection, keepaliveInterval, nodeMessagePool, reliableClient)
}

func newNodeSession(
	parent context.Context,
	nodeID, projectID, cloudID string,
	connection conn.Connection,
	keepaliveInterval time.Duration,
	nodeMessagePool *common.NodeMessagePool,
	reliableClient reliableclient.Interface,
) *NodeSession {
	ctx, cancelFunc := context.WithCancel(parent)
	return &NodeSession{
		ctx:               ctx,
		cancelFunc:        cancelFunc,
		nodeID:            nodeID,
		projectID:         projectID,
		connection:        connection,
		keepaliveInterval: keepaliveInterval,
		keepaliveChan:     make(chan struct{}, 1),
		nodeMessagePool:   nodeMessagePool,
		reliableClient:    reliableClient,
		terminateErr:      NoErr,
		cloudID:           cloudID,
	}
}

func (ns *NodeSession) GetNodeID() string {
	return ns.nodeID
}

// KeepAliveMessage receive keepalive message from edge node
func (ns *NodeSession) KeepAliveMessage() {
	select {
	case ns.keepaliveChan <- struct{}{}:
	default:
		klog.Warningf("keepaliveChan is full for %s", ns.nodeID)
	}
}

// ReceiveMessageAck receive the message ack from edge node
func (ns *NodeSession) ReceiveMessageAck(parentID string) {
	if ackChan, exists := ns.ackMessageCache.LoadAndDelete(parentID); exists {
		close(ackChan.(chan struct{}))
	}
}

// Start the main goroutine responsible for serving node session
func (ns *NodeSession) Start() {
	klog.Infof("Start session for edge node %s", ns.nodeID)

	go ns.KeepAliveCheck()
	go ns.SendAckMessage()
	if ns.checkpointStore != nil {
		go ns.persistCheckpointACKs()
	}
	go ns.SendNoAckMessage()
	if ns.certificateSync != nil {
		go ns.syncCertificates()
	}

	if ns.legacyBroadcast != nil {
		go ns.syncLegacyBroadcastRevocations()
	}

	<-ns.ctx.Done()
}

// KeepAliveCheck
// A goroutine running KeepAliveCheck is started for each connection.
func (ns *NodeSession) KeepAliveCheck() {
	keepaliveTimer := time.NewTimer(ns.keepaliveInterval)

	for {
		// timer may be not active, and fired
		if !keepaliveTimer.Stop() {
			select {
			case <-keepaliveTimer.C:
			default:
			}
		}

		keepaliveTimer.Reset(ns.keepaliveInterval)

		select {
		case <-ns.ctx.Done():
			return

		case _, ok := <-ns.keepaliveChan:
			if !ok {
				klog.Errorf("Stop keepalive check for node: %s", ns.nodeID)
				return
			}
			klog.V(4).Infof("Node %s is still alive", ns.nodeID)

		case <-keepaliveTimer.C:
			klog.Errorf("timeout to receive keepalive for node %s", ns.nodeID)

			ns.SetTerminateErr(TransportErr)

			// Terminating node session
			ns.Terminating()
		}
	}
}

// SendAckMessage loops forever sending message that require acknowledgment
// to the edge node until an error is encountered (or the connection is closed).
func (ns *NodeSession) SendAckMessage() {
	for {
		select {
		case <-ns.ctx.Done():
			return

		default:
			exit, err := ns.syncAckMessage()
			if err != nil {
				klog.Errorf("syncAckMessage err: %v", err)
			}

			if exit {
				ns.Terminating()

				// exit loop
				return
			}
		}
	}
}

// SendNoAckMessage loops forever sending the message that does not require acknowledgment
// to the edge node until an error is encountered (or the connection is closed).
func (ns *NodeSession) SendNoAckMessage() {
	for {
		select {
		case <-ns.ctx.Done():
			return

		default:
			exit, err := ns.syncNoAckMessage()
			if err != nil {
				klog.Errorf("syncNoAckMessage err: %v", err)
			}

			if exit {
				ns.Terminating()

				// exit loop
				return
			}
		}
	}
}

// Terminating terminates the node session and it is called when the client goes offline,
// It will shutdown the message queue and the goroutine associated with it will exit.
func (ns *NodeSession) Terminating() {
	ns.terminate(true)
}

// OnReadTransportErr stops this exact session after the transport has already closed.
func (ns *NodeSession) OnReadTransportErr() {
	ns.SetTerminateErr(TransportErr)
	ns.terminate(false)
}

func (ns *NodeSession) terminate(closeTransport bool) {
	ns.stopOnce.Do(func() {
		ns.cancelFunc()
		ns.nodeMessagePool.ShutDown()
		if closeTransport {
			_ = ns.connection.Close()
		}
	})
}

func (ns *NodeSession) SetTerminateErr(terminateErr int32) {
	atomic.CompareAndSwapInt32(&ns.terminateErr, NoErr, terminateErr)
}

func (ns *NodeSession) GetTerminateErr() int32 {
	return atomic.LoadInt32(&ns.terminateErr)
}

func (ns *NodeSession) syncNoAckMessage() (bool, error) {
	key, quit := ns.nodeMessagePool.NoAckMessageQueue.Get()
	if quit {
		ns.SetTerminateErr(QueueShutdownErr)
		return true, fmt.Errorf("NoAckMessageQueue for node %s has shutdown", ns.nodeID)
	}

	defer func() {
		// NoAckMessage will be deleted no matter send success or failure
		ns.nodeMessagePool.NoAckMessageQueue.Forget(key)
		// You must call Done with item when you have finished processing it.
		ns.nodeMessagePool.NoAckMessageQueue.Done(key)
	}()

	msg, err := ns.nodeMessagePool.GetNoAckMessage(key.(string))
	if err != nil {
		return false, err
	}

	defer func() {
		// delete message from the store
		if err := ns.nodeMessagePool.NoAckMessageStore.Delete(msg); err != nil {
			klog.Errorf("failed to delete message from store, err: %v", err)
		}
	}()

	if model.IsNodeStopped(msg) {
		ns.SetTerminateErr(NodeStopErr)
		klog.Warningf("node %s is deleted, message for node will be cleaned up", ns.nodeID)
		return true, nil
	}

	klog.V(4).Infof("send message to node %s, %s, content %s", ns.nodeID, msg.String(), msg.Content)

	var errWrite error
	if secret := ns.legacyCertificateQuerySecret(msg); secret != nil {
		wire := common.DeepCopy(msg)
		common.TrimMessage(wire)
		errWrite = ns.sendLegacyCertificateQueryReply(wire, secret)
	} else {
		common.TrimMessage(msg)
		errWrite = ns.writeOrderedMessage(msg, nil)
	}
	if err := errWrite; err != nil {
		ns.SetTerminateErr(TransportErr)
		return true, fmt.Errorf("send message to edge node %s err: %v", ns.nodeID, err)
	}

	return false, nil
}

func (ns *NodeSession) syncAckMessage() (bool, error) {
	key, quit := ns.nodeMessagePool.AckMessageQueue.Get()
	if quit {
		ns.SetTerminateErr(QueueShutdownErr)
		return true, fmt.Errorf("AckMessageQueue for node %s has shutdown", ns.nodeID)
	}
	defer ns.nodeMessagePool.AckMessageQueue.Done(key)
	switch replay := key.(type) {
	case PodReadinessReplay:
		return ns.sendPodReadinessReplay(replay)
	case PodTerminationReplay:
		return ns.sendPodTerminationReplay(replay)
	}

	msg, err := ns.nodeMessagePool.GetAckMessage(key.(string))
	if err != nil {
		return false, err
	}

	klog.V(4).Infof("send message to node %s, %s, content %s", ns.nodeID, msg.String(), msg.Content)

	copyMsg := common.DeepCopy(msg)
	common.TrimMessage(copyMsg)

	if ns.checkpointStore != nil {
		err = ns.sendOnDemandAckMessage(copyMsg, msg, key.(string))
		if errors.Is(err, errCheckpointRequeued) {
			return false, nil
		}
		if err == nil && msg.GetOperation() == beehivemodel.DeleteOperation {
			delete(ns.podReplayFloor, key.(string))
			ns.nodeMessagePool.DropAckMessageIfCurrent(key.(string), msg)
		}
	} else {
		err = ns.sendMessageWithRetry(copyMsg, msg)
	}
	switch {
	case err == nil:
		// no err, forget this key and return
		ns.nodeMessagePool.AckMessageQueue.Forget(key)
		return false, nil

	case errors.Is(err, context.Canceled) && ns.ctx.Err() != nil:
		return true, nil // The session has already stopped or been replaced.

	case err == ErrWaitTimeout:
		// if err is timeout err, we will add the message to queue again
		ns.nodeMessagePool.AckMessageQueue.AddRateLimited(key)
		return false, fmt.Errorf("send message to node %s err: %v, message: %s", ns.nodeID, err, msg.String())

	default:
		ns.SetTerminateErr(TransportErr)
		// if err is Transport Error, we will terminating node session
		return true, err
	}
}

func (ns *NodeSession) sendMessageWithRetry(copyMsg, msg *beehivemodel.Message) error {
	if err := ns.writeWithAck(copyMsg, nil, 5); err != nil {
		return err
	}
	ns.saveSuccessPoint(msg)
	return nil
}

type transportWriteError struct{ error }

func (e transportWriteError) Unwrap() error { return e.error }

// writeWithAck implements the existing wire acknowledgement independently of
// where (or whether) the caller persists a sync point.
func (ns *NodeSession) writeWithAck(msg *beehivemodel.Message, beforeWrite func(context.Context) error, attempts int) error {
	return ns.writeWithAckGuard(msg, beforeWrite, nil, attempts)
}

// writeWithAckGuard separates admission checks that must be ordered with
// the actual transport write from preparation that may wait on rate tokens.
func (ns *NodeSession) writeWithAckGuard(msg *beehivemodel.Message, beforeWrite func(context.Context) error, atWrite func() error, attempts int) error {
	return ns.writeWithAckTimeout(msg, beforeWrite, atWrite, attempts, sendRetryInterval)
}

func (ns *NodeSession) writeWithAckTimeout(msg *beehivemodel.Message, beforeWrite func(context.Context) error, atWrite func() error, attempts int, timeout time.Duration) error {
	ackChan := make(chan struct{})
	ns.ackMessageCache.Store(msg.GetID(), ackChan)
	defer ns.ackMessageCache.Delete(msg.GetID())

	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for attempt := 0; attempt < attempts; attempt++ {
		if beforeWrite != nil {
			if err := beforeWrite(ns.ctx); err != nil {
				return err
			}
		}
		if err := ns.ctx.Err(); err != nil {
			return err
		}
		select {
		case <-ackChan:
			return nil
		default:
		}
		if err := ns.writeOrderedMessage(msg, atWrite); err != nil {
			return err
		}
		if timer == nil {
			timer = time.NewTimer(timeout)
		} else {
			timer.Reset(timeout)
		}
		select {
		case <-ackChan:
			return nil
		case <-ns.ctx.Done():
			return ns.ctx.Err()
		case <-timer.C:
		}
	}
	return ErrWaitTimeout
}

func (ns *NodeSession) saveSuccessPoint(msg *beehivemodel.Message) {
	switch {
	case msg.GetGroup() == deviceconst.GroupTwin:
		// TODO: save device info
		return

	case msg.GetGroup() == edgeconst.GroupResource:
		resourceNamespace, _ := messagelayer.GetNamespace(*msg)
		if resourceNamespace == v2.NullNamespace {
			ns.saveNonNamespaceResourceSuccess(msg)
		} else {
			ns.saveNamespaceResourceSuccess(msg)
		}
	}

	klog.V(4).Infof("saveSuccessPoint successfully for message: %s", msg.GetResource())
}

func (ns *NodeSession) saveNamespaceResourceSuccess(msg *beehivemodel.Message) {
	resourceNamespace, _ := messagelayer.GetNamespace(*msg)
	resourceName, _ := messagelayer.GetResourceName(*msg)
	resourceType, _ := messagelayer.GetResourceType(*msg)

	resourceUID, err := common.GetMessageUID(*msg)
	if err != nil {
		klog.Errorf("failed to get message UID %v, err: %v", msg, err)
		return
	}

	objectSyncName := synccontroller.BuildObjectSyncName(ns.nodeID, resourceUID)

	if msg.GetOperation() == beehivemodel.DeleteOperation {
		ns.deleteSuccessPoint(resourceNamespace, objectSyncName, msg)
		return
	}

	objectSync, err := ns.reliableClient.
		ReliablesyncsV1alpha1().
		ObjectSyncs(resourceNamespace).
		Get(context.Background(), objectSyncName, metav1.GetOptions{})

	switch {
	case err == nil:

	case apierrors.IsNotFound(err):
		// create objectSync if not found
		objectSync = &v1alpha1.ObjectSync{
			ObjectMeta: metav1.ObjectMeta{
				Name:      objectSyncName,
				Namespace: resourceNamespace,
			},
			Spec: v1alpha1.ObjectSyncSpec{
				ObjectAPIVersion: util.GetMessageAPIVersion(msg),
				ObjectKind:       util.GetMessageResourceType(msg),
				ObjectName:       resourceName,
			},
		}

		if objectSync.Spec.ObjectKind == "" {
			klog.ErrorS(nil, "failed to init objectSync, ObjectKind is empty",
				"objectSyncName", objectSyncName,
				"resourceType", resourceType,
				"resourceNamespace", resourceNamespace,
				"resourceName", resourceName,
				"message", msg.GetContent())
			return
		}

		objectSync, err = ns.reliableClient.
			ReliablesyncsV1alpha1().
			ObjectSyncs(resourceNamespace).
			Create(context.Background(), objectSync, metav1.CreateOptions{})
		if err != nil {
			klog.Errorf("Failed to create objectSync: %s, err: %v", objectSyncName, err)
			return
		}

	default:
		// request objectSync from KubeAPIServer err
		klog.Errorf("Failed to get objectSync: %s, err: %v", objectSyncName, err)
		return
	}

	objectSync.Status.ObjectResourceVersion = msg.GetResourceVersion()
	_, err = ns.reliableClient.
		ReliablesyncsV1alpha1().
		ObjectSyncs(resourceNamespace).
		UpdateStatus(context.Background(), objectSync, metav1.UpdateOptions{})

	if err != nil {
		klog.ErrorS(err, "failed to update objectSync",
			"objectSyncName", objectSyncName,
			"resourceType", resourceType,
			"resourceNamespace", resourceNamespace,
			"resourceName", resourceName)
		return
	}
}

func (ns *NodeSession) saveNonNamespaceResourceSuccess(msg *beehivemodel.Message) {
	resourceNamespace, _ := messagelayer.GetNamespace(*msg)
	resourceName, _ := messagelayer.GetResourceName(*msg)
	resourceType, _ := messagelayer.GetResourceType(*msg)

	resourceUID, err := common.GetMessageUID(*msg)
	if err != nil {
		klog.Errorf("failed to get message UID %v, err: %v", msg, err)
		return
	}

	clusterObjectSyncName := synccontroller.BuildObjectSyncName(ns.nodeID, resourceUID)

	if msg.GetOperation() == beehivemodel.DeleteOperation {
		ns.deleteSuccessPoint(resourceNamespace, clusterObjectSyncName, msg)
		return
	}

	clusterObjectSync, err := ns.reliableClient.
		ReliablesyncsV1alpha1().ClusterObjectSyncs().
		Get(context.Background(), clusterObjectSyncName, metav1.GetOptions{})

	switch {
	case err == nil:

	case apierrors.IsNotFound(err):
		// create clusterObjectSync if not found
		clusterObjectSync = &v1alpha1.ClusterObjectSync{
			ObjectMeta: metav1.ObjectMeta{
				Name: clusterObjectSyncName,
			},
			Spec: v1alpha1.ObjectSyncSpec{
				ObjectAPIVersion: util.GetMessageAPIVersion(msg),
				ObjectKind:       util.GetMessageResourceType(msg),
				ObjectName:       resourceName,
			},
		}

		if clusterObjectSync.Spec.ObjectKind == "" {
			klog.ErrorS(nil, "failed to init objectSync, ObjectKind is empty",
				"objectSyncName", clusterObjectSyncName,
				"resourceType", resourceType,
				"resourceName", resourceName,
				"message", msg.GetContent())
			return
		}

		clusterObjectSync, err = ns.reliableClient.
			ReliablesyncsV1alpha1().ClusterObjectSyncs().
			Create(context.Background(), clusterObjectSync, metav1.CreateOptions{})
		if err != nil {
			klog.Errorf("Failed to create clusterObjectSync: %s, err: %v", clusterObjectSyncName, err)
			return
		}

	default:
		// request clusterObjectSync from KubeAPIServer err
		klog.Errorf("Failed to get clusterObjectSync: %s, err: %v", clusterObjectSyncName, err)
		return
	}

	clusterObjectSync.Status.ObjectResourceVersion = msg.GetResourceVersion()
	_, err = ns.reliableClient.
		ReliablesyncsV1alpha1().ClusterObjectSyncs().
		UpdateStatus(context.Background(), clusterObjectSync, metav1.UpdateOptions{})

	if err != nil {
		klog.ErrorS(err, "failed to update clusterObjectSync",
			"objectSyncName", clusterObjectSyncName,
			"resourceType", resourceType,
			"resourceName", resourceName)
		return
	}
}

func (ns *NodeSession) deleteSuccessPoint(resourceNamespace, objectSyncName string, msg *beehivemodel.Message) {
	if resourceNamespace == v2.NullNamespace {
		err := ns.reliableClient.
			ReliablesyncsV1alpha1().ClusterObjectSyncs().
			Delete(context.Background(), objectSyncName, *metav1.NewDeleteOptions(0))
		if err != nil && !apierrors.IsNotFound(err) {
			klog.Errorf("Delete ClusterObjectSync %s error: %v", objectSyncName, err)
		}
	} else {
		err := ns.reliableClient.
			ReliablesyncsV1alpha1().
			ObjectSyncs(resourceNamespace).
			Delete(context.Background(), objectSyncName, *metav1.NewDeleteOptions(0))
		if err != nil && !apierrors.IsNotFound(err) {
			klog.Errorf("Delete ObjectSync %s/%s error: %v", resourceNamespace, objectSyncName, err)
		}
	}

	if err := ns.nodeMessagePool.AckMessageStore.Delete(msg); err != nil {
		klog.Errorf("failed to delete message %v, err: %v", msg, err)
	}
}

func (ns *NodeSession) GetNodeConnectedCloudID() string {
	return ns.cloudID
}

func (ns *NodeSession) GetNodeMessagePool() *common.NodeMessagePool {
	return ns.nodeMessagePool
}
