package cloudhub

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/session"
	"github.com/kubeedge/kubeedge/cloud/pkg/edgecontroller/constants"
)

func TestPodReadinessReplayOnReconnectAndStatusChange(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "edge-a", Labels: map[string]string{constants.EdgeNodeLabel: ""}},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}},
	}
	media := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workloads", Name: "media", UID: "media-uid", ResourceVersion: "1"},
		Spec:       corev1.PodSpec{NodeName: node.Name},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionFalse},
			{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
		}},
	}
	otherNode := media.DeepCopy()
	otherNode.Name, otherNode.Spec.NodeName = "other-node", "edge-b"
	otherNamespace := media.DeepCopy()
	otherNamespace.Name, otherNamespace.Namespace = "other-namespace", "unrelated"
	failedProbe := media.DeepCopy()
	failedProbe.Name, failedProbe.Status.Conditions[1].Status = "failed-probe", corev1.ConditionFalse
	waitingGate := media.DeepCopy()
	waitingGate.Name = "waiting-gate"
	waitingGate.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: "test.invalid/ready"}}
	kube := fake.NewSimpleClientset(node, media, otherNode, otherNamespace, failedProbe, waitingGate)
	infs := informers.NewSharedInformerFactory(kube, 0)
	core := infs.Core().V1()
	pool := common.InitNodeMessagePool(node.Name)
	defer pool.ShutDown()
	c, err := newPodReadinessResync(core.Pods(), core.Nodes(), "workloads", func(n string) *common.NodeMessagePool {
		if n == node.Name {
			return pool
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	infs.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), c.pods.HasSynced, c.nodeSync) {
		t.Fatal("informer caches did not sync")
	}
	go c.run(ctx)
	recovered := node.DeepCopy()
	recovered.Status.Conditions[0].Status = corev1.ConditionTrue
	if _, err := kube.CoreV1().Nodes().UpdateStatus(ctx, recovered, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	expect := func(rv string) {
		t.Helper()
		if err := wait.PollImmediate(10*time.Millisecond, 5*time.Second, func() (bool, error) {
			return pool.AckMessageQueue.Len() > 0, nil
		}); err != nil {
			t.Fatal("no readiness replay was queued")
		}
		item, _ := pool.AckMessageQueue.Get()
		defer pool.AckMessageQueue.Done(item)
		replay := item.(session.PodReadinessReplay)
		pod := replay.Source.ReadinessPod(node.Name, replay)
		if pod == nil || pod.UID != media.UID || pod.ResourceVersion != rv || pod.Status.Conditions[0].Status != corev1.ConditionFalse {
			t.Fatal("readiness snapshot did not match the current Pod")
		}
		if replay.Source.ReadinessPod(otherNode.Spec.NodeName, replay) != nil {
			t.Fatal("snapshot leaked to a different node")
		}
		replay.UID = "a-replaced-uid"
		if replay.Source.ReadinessPod(node.Name, replay) != nil {
			t.Fatal("recreated Pod was admitted under its old UID")
		}
	}
	expect("1")

	ready := media.DeepCopy()
	ready.ResourceVersion, ready.Status.Conditions[0].Status = "2", corev1.ConditionTrue
	if _, err := kube.CoreV1().Pods(ready.Namespace).UpdateStatus(ctx, ready, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := wait.PollImmediate(10*time.Millisecond, time.Second, func() (bool, error) {
		x, ok, err := c.pods.GetStore().GetByKey("workloads/media")
		return ok && x.(*corev1.Pod).ResourceVersion == "2", err
	}); err != nil {
		t.Fatal(err)
	}
	regressed := media.DeepCopy()
	regressed.ResourceVersion = "3"
	if _, err := kube.CoreV1().Pods(regressed.Namespace).UpdateStatus(ctx, regressed, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	expect("3") // Cloud status regressed after the session was already connected.
	if pool.AckMessageQueue.Len() != 0 {
		t.Fatal("unexpected replay outside the candidate set")
	}
}
