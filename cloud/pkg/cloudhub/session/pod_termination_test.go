package session

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"

	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
)

type testTerminationSource struct {
	pod   *corev1.Pod
	err   error
	calls int
}

func (s *testTerminationSource) TerminatingPod(ctx context.Context, node string, pool *common.NodeMessagePool, r PodTerminationReplay) (*corev1.Pod, error) {
	s.calls++
	return s.pod, s.err
}

func terminationFixture() (*testTerminationSource, PodTerminationReplay) {
	p := checkpointPod()
	ts := metav1.NewTime(time.Now().Add(-time.Hour))
	grace := int64(605)
	p.DeletionTimestamp, p.DeletionGracePeriodSeconds, p.ResourceVersion, p.Spec.NodeName = &ts, &grace, "5", "edge-1"
	p.Spec.Containers = []corev1.Container{{Name: "streamd", Lifecycle: &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{"drain"}}}}}}
	s := &testTerminationSource{pod: p}
	return s, PodTerminationReplay{Source: s, Namespace: p.Namespace, Name: p.Name, UID: p.UID}
}

func TestPodTerminationPreservesGraceAndFencesOldUpserts(t *testing.T) {
	ns, conn, kube := newCheckpointSession(t)
	source, r := terminationFixture()
	pool := ns.nodeMessagePool
	pool.AckMessageQueue.Add(r)
	pool.AckMessageQueue.Add(r)
	older := checkpointPod()
	older.ResourceVersion = "4"
	enqueueAckMessage(pool, onDemandMessage(model.UpdateOperation, "4", older))
	conn.EXPECT().WriteMessageAsync(gomock.Any()).DoAndReturn(func(msg *model.Message) error {
		assertReplayPodDecodes(t, msg, source.pod)
		p := msg.GetContent().(*corev1.Pod)
		if msg.GetOperation() != model.UpdateOperation || msg.GetResource() != "default/pod/media" ||
			msg.GetResourceVersion() != "5" || p.UID != r.UID || !p.DeletionTimestamp.Equal(source.pod.DeletionTimestamp) ||
			*p.DeletionGracePeriodSeconds != 605 || p.Spec.Containers[0].Lifecycle.PreStop.Exec.Command[0] != "drain" {
			t.Fatal("termination replay lost Pod identity or grace semantics")
		}
		ns.ReceiveMessageAck(msg.GetID())
		return nil
	}).Times(1)
	consumeOne(t, ns)
	consumeOne(t, ns)
	if len(kube.Actions()) != 0 || len(ns.checkpointACKs) != 0 || len(ns.checkpointDeletes) != 0 ||
		source.calls != 1 || pool.AckMessageQueue.Len() != 0 || ns.podReplayFloor[string(r.UID)] != 5 {
		t.Fatal("duplicate replay, checkpoint change or missing floor")
	}
}

func TestPodTerminationRespectsPendingWorkload(t *testing.T) {
	for _, op := range []string{model.DeleteOperation, model.UpdateOperation} {
		t.Run(op, func(t *testing.T) {
			ns, _, _ := newCheckpointSession(t)
			src, r := terminationFixture()
			pool := ns.nodeMessagePool
			pool.AckMessageQueue.Add(r)
			pending := onDemandMessage(op, "6", src.pod)
			enqueueAckMessage(pool, pending)
			consumeOne(t, ns)
			got, err := pool.GetAckMessage(string(r.UID))
			if err != nil || got != pending || pool.AckMessageQueue.Len() != 1 {
				t.Fatal("pending work was displaced")
			}
		})
	}
}

func TestPodTerminationRetriesRevalidate(t *testing.T) {
	for _, timeout := range []bool{true, false} {
		ns, conn, _ := newCheckpointSession(t)
		src, r := terminationFixture()
		q := ns.nodeMessagePool.AckMessageQueue
		q.Add(r)
		if timeout {
			conn.EXPECT().WriteMessageAsync(gomock.Any()).Return(nil).Times(1)
		} else {
			src.err = errors.New("lookup failed")
		}
		consumeOne(t, ns)
		if timeout {
			if ns.podReplayFloor[string(r.UID)] != 5 {
				t.Fatal("lost ACK did not fence stale updates")
			}
			src.pod = nil // Removed between attempts.
		}
		want := 3
		if timeout {
			want = 2
		}
		for i := 1; i < want; i++ {
			if err := wait.PollImmediate(time.Millisecond, time.Second, func() (bool, error) { return q.Len() > 0, nil }); err != nil {
				t.Fatal("missing retry")
			}
			consumeOne(t, ns)
		}
		if src.calls != want || q.NumRequeues(r) != 0 || q.Len() != 0 {
			t.Fatal("unbounded retry or stale read")
		}
	}
}
