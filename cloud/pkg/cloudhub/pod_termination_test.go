package cloudhub

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	kt "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/common"
	"github.com/kubeedge/kubeedge/cloud/pkg/cloudhub/session"
	"github.com/kubeedge/kubeedge/cloud/pkg/edgecontroller/constants"
)

func TestPodTerminationReconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "edge", Labels: map[string]string{constants.EdgeNodeLabel: "", "drained": "yes"}},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}}}
	ts := metav1.NewTime(time.Now().Add(-time.Hour))
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "media", UID: "old", ResourceVersion: "2", DeletionTimestamp: &ts}, Spec: corev1.PodSpec{NodeName: n.Name},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}, {Type: corev1.ContainersReady, Status: corev1.ConditionTrue}}}}
	sibling := p.DeepCopy()
	sibling.Name, sibling.UID, sibling.DeletionTimestamp, sibling.Status.Conditions = "other", "other", nil, nil
	out := p.DeepCopy()
	out.Namespace = "unrelated"
	elsewhere := p.DeepCopy()
	elsewhere.Spec.NodeName, elsewhere.Name = "elsewhere", "remote"
	kube := fake.NewSimpleClientset(n, p, sibling, out, elsewhere)
	infs := informers.NewSharedInformerFactory(kube, 0)
	core := infs.Core().V1()
	pool := common.InitNodeMessagePool(n.Name)
	defer pool.ShutDown()
	c, err := newPodReadinessResync(core.Pods(), core.Nodes(), "default", func(node string) *common.NodeMessagePool { return pool })
	if err != nil {
		t.Fatal(err)
	}
	if c.termination != nil || c.needsResync(p) {
		t.Fatal("termination must be opt-in and separate from readiness")
	}
	c.termination, err = newPodTerminationResync(c, kube.CoreV1().Pods("default"), "drained=yes")
	if err != nil {
		t.Fatal(err)
	}
	infs.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), c.pods.HasSynced, c.nodeSync) {
		t.Fatal("informer sync")
	}
	c.termination.replay(ctx, n.Name)
	if pool.AckMessageQueue.Len() != 0 {
		t.Fatal("replay on unready node")
	}
	go c.run(ctx)
	ready := n.DeepCopy()
	ready.Status.Conditions[0].Status = corev1.ConditionTrue
	if _, err := kube.CoreV1().Nodes().UpdateStatus(ctx, ready, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	take := func() session.PodTerminationReplay {
		t.Helper()
		if err := wait.PollImmediate(5*time.Millisecond, 3*time.Second, func() (bool, error) { return pool.AckMessageQueue.Len() > 0, nil }); err != nil {
			t.Fatal("no termination replay")
		}
		v, _ := pool.AckMessageQueue.Get()
		defer pool.AckMessageQueue.Done(v)
		r, ok := v.(session.PodTerminationReplay)
		if !ok || r.UID != p.UID || r.Namespace != p.Namespace || r.Name != p.Name {
			t.Fatalf("unexpected key: %#v", v)
		}
		return r
	}
	r := take()       // Node Ready transition after an early connection.
	c.enqueue(n.Name) // reconnect while Ready
	if take() != r {
		t.Fatal("unexpected reconnect key")
	}
	if pool.AckMessageQueue.Len() != 0 {
		t.Fatal("unrelated Pod was queued")
	}
	wrong := common.InitNodeMessagePool(n.Name)
	defer wrong.ShutDown()
	if got, err := r.Source.TerminatingPod(ctx, n.Name, wrong, r); got != nil || err != nil {
		t.Fatal("stale session accepted")
	}
	if got, err := r.Source.TerminatingPod(ctx, n.Name, pool, r); got == nil || err != nil || got.UID != p.UID {
		t.Fatal("live terminating Pod missing")
	}
}

func TestPodTerminationLiveGuards(t *testing.T) {
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "edge", Labels: map[string]string{constants.EdgeNodeLabel: "", "drained": "yes"}},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}
	ts := metav1.Now()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: "default", UID: "uid", DeletionTimestamp: &ts}, Spec: corev1.PodSpec{NodeName: n.Name}}
	for _, tc := range []string{"replaced", "gone", "not deleting", "moved", "lost session", "selector mismatch", "different namespace", "pending"} {
		t.Run(tc, func(t *testing.T) {
			live := pod.DeepCopy()
			live.Status.Phase = corev1.PodRunning
			node := n.DeepCopy()
			switch tc {
			case "replaced":
				live.UID = "new"
			case "not deleting":
				live.DeletionTimestamp = nil
			case "moved":
				live.Spec.NodeName = "other"
			case "selector mismatch":
				node.Labels["drained"] = "no"
			case "pending":
				live.Status.Phase = corev1.PodPending
			}
			kube := fake.NewSimpleClientset()
			if tc != "gone" {
				if err := kube.Tracker().Add(live); err != nil {
					t.Fatal(err)
				}
			}
			core := informers.NewSharedInformerFactory(kube, 0).Core().V1()
			if err := core.Nodes().Informer().GetStore().Add(node); err != nil {
				t.Fatal(err)
			}
			pool := common.InitNodeMessagePool(n.Name)
			defer pool.ShutDown()
			current := pool
			owner := &podReadinessResync{nodes: core.Nodes().Lister(), namespace: "default", poolFor: func(string) *common.NodeMessagePool { return current }}
			c, err := newPodTerminationResync(owner, kube.CoreV1().Pods("default"), "drained=yes")
			if err != nil {
				t.Fatal(err)
			}
			if tc == "lost session" {
				kube.PrependReactor("get", "pods", func(kt.Action) (bool, runtime.Object, error) {
					current = nil
					return false, nil, nil
				})
			}
			r := session.PodTerminationReplay{Source: c, Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID}
			if tc == "different namespace" {
				r.Namespace = "elsewhere"
			}
			got, err := c.TerminatingPod(context.Background(), n.Name, pool, r)
			if err != nil || (got != nil) != (tc == "pending") {
				t.Fatalf("got %v, err %v", got, err)
			}
			for _, a := range kube.Actions() {
				if a.GetVerb() != "get" || a.GetResource().Resource != "pods" {
					t.Fatalf("unexpected API operation %v", a)
				}
			}
		})
	}
}
