package cloudhub

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/time/rate"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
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
	if err := c.indexTerminatingPods(); err != nil {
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
	c.termination.schedule(context.Background())
	if take() != r {
		t.Fatal("periodic replay lost unchanged UID")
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

func TestPodTerminationPeriodic(t *testing.T) {
	kube := fake.NewSimpleClientset()
	core := informers.NewSharedInformerFactory(kube, 0).Core().V1()
	pool := common.InitNodeMessagePool("edge")
	defer pool.ShutDown()
	var current *common.NodeMessagePool
	owner, err := newPodReadinessResync(core.Pods(), core.Nodes(), "default", func(string) *common.NodeMessagePool { return current })
	if err != nil {
		t.Fatal(err)
	}
	defer owner.queue.ShutDown()
	if err := owner.indexTerminatingPods(); err != nil {
		t.Fatal(err)
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "edge", Labels: map[string]string{constants.EdgeNodeLabel: "", "selected": "yes"}}, Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}
	if err := core.Nodes().Informer().GetStore().Add(node); err != nil {
		t.Fatal(err)
	}
	deadline := metav1.NewTime(time.Now().Add(-time.Hour))
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: "default", UID: "old", DeletionTimestamp: &deadline}, Spec: corev1.PodSpec{NodeName: "edge"}}
	if err := owner.pods.GetStore().Add(pod); err != nil {
		t.Fatal(err)
	}
	for raw, want := range map[string]time.Duration{"0": 0, "bad": 5 * time.Minute, "10": 5 * time.Minute, "10m": 10 * time.Minute, "": 5 * time.Minute} {
		t.Setenv("CLOUDHUB_TERMINATION_REPLAY_INTERVAL", raw)
		controller, err := newPodTerminationResync(owner, kube.CoreV1().Pods("default"), "selected=yes")
		if err != nil || controller.interval != want {
			t.Fatalf("interval %s: %v %v", raw, controller, err)
		}
		owner.termination = controller
	}
	controller := owner.termination
	registry := prometheus.NewRegistry()
	registry.MustRegister(controller)
	check := func(online float64) {
		t.Helper()
		metrics, err := registry.Gather()
		if err != nil || len(metrics) != 2 || metrics[0].Metric[0].Gauge.GetValue() != float64(deadline.Unix()) || metrics[1].Metric[0].Gauge.GetValue() != online {
			t.Fatalf("metrics: %v %v", metrics, err)
		}
	}
	check(0)
	controller.schedule(context.Background())
	current = pool
	check(1)
	pool.AckMessageQueue.Add("workload")
	controller.schedule(context.Background())
	if pool.AckMessageQueue.Len() != 2 || owner.queue.Len() != 0 {
		t.Fatal("expected independent ACK keys and no periodic work on the readiness queue")
	}
	item, _ := pool.AckMessageQueue.Get()
	pool.AckMessageQueue.Done(item)
	if item != "workload" {
		t.Fatal(item)
	}
	controller.interval = time.Millisecond * 10
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); controller.run(ctx) }()
	for round := 0; round < 2; round++ {
		if err := wait.PollImmediate(time.Millisecond, time.Second, func() (bool, error) { return pool.AckMessageQueue.Len() > 0, nil }); err != nil {
			t.Fatal(err)
		}
		key, _ := pool.AckMessageQueue.Get()
		pool.AckMessageQueue.Done(key)
		if replay, ok := key.(session.PodTerminationReplay); !ok || replay.UID != pod.UID || replay.Source != controller {
			t.Fatal(key)
		}
	}
	cancel()
	<-done
	if err := owner.pods.GetStore().Delete(pod); err != nil {
		t.Fatal(err)
	}
	if metrics, err := registry.Gather(); err != nil || len(metrics) != 0 {
		t.Fatal("stale UID", metrics, err)
	}

	owner.budget.SetLimit(rate.Inf)
	for index := 0; index < 201; index++ {
		target := node.DeepCopy()
		if index < 100 {
			target.Name = fmt.Sprintf("edge-%d", index)
			if err := core.Nodes().Informer().GetStore().Add(target); err != nil {
				t.Fatal(err)
			}
		}
		candidate := pod.DeepCopy()
		candidate.Name = fmt.Sprintf("media-%d", index)
		candidate.UID = types.UID(candidate.Name)
		candidate.Spec.NodeName = target.Name
		if err := owner.pods.GetStore().Add(candidate); err != nil {
			t.Fatal(err)
		}
	}
	controller.schedule(context.Background())
	if pool.AckMessageQueue.Len() != 201 || owner.queue.Len() != 0 {
		t.Fatalf("ACK keys: %d, readiness backlog: %d", pool.AckMessageQueue.Len(), owner.queue.Len())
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
