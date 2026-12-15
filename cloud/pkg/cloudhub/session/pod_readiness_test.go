package session

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	kt "k8s.io/client-go/testing"

	"github.com/kubeedge/beehive/pkg/core/model"
)

type testReadinessSource struct{ pod *corev1.Pod }

func (s *testReadinessSource) ReadinessPod(string, PodReadinessReplay) *corev1.Pod {
	return s.pod
}

func TestPodReadinessReplayUsesOnlyPointReadAndNormalUpdate(t *testing.T) {
	for _, tc := range []struct {
		name, confirmed, pending string
		disappears, wantWrite    bool
	}{
		{name: "missing checkpoint", wantWrite: true},
		{name: "same confirmed version", confirmed: "2", wantWrite: true},
		{name: "newer confirmed version", confirmed: "3"},
		{name: "pending delete", confirmed: "1", pending: model.DeleteOperation},
		{name: "newer workload queued", confirmed: "1", pending: model.UpdateOperation},
		{name: "removed during lookup", confirmed: "1", disappears: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var records []runtime.Object
			if tc.confirmed != "" {
				r := trackedDeleteRecord()
				if err := unstructured.SetNestedField(r.Object, tc.confirmed, "status", "objectResourceVersion"); err != nil {
					t.Fatal(err)
				}
				records = append(records, r)
			}
			ns, conn, kube := newCheckpointSession(t, records...)
			pod := checkpointPod()
			pod.ResourceVersion = "2"
			source := &testReadinessSource{pod}
			replay := PodReadinessReplay{Source: source, Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID}
			pool := ns.nodeMessagePool
			if tc.disappears {
				kube.PrependReactor("get", "objectsyncs", func(kt.Action) (bool, runtime.Object, error) {
					source.pod = nil
					return false, nil, nil
				})
			}
			pool.AckMessageQueue.Add(replay)
			pool.AckMessageQueue.Add(replay)
			var workload *model.Message
			if tc.pending != "" {
				workload = onDemandMessage(tc.pending, "3", pod)
				enqueueAckMessage(pool, workload)
			}
			if tc.wantWrite {
				conn.EXPECT().WriteMessageAsync(gomock.Any()).DoAndReturn(func(wire *model.Message) error {
					assertReplayPodDecodes(t, wire, pod)
					if wire.GetOperation() != model.UpdateOperation || wire.GetResourceVersion() != "2" || wire.GetResource() != "default/pod/media" {
						t.Fatal("unexpected readiness snapshot")
					}
					ns.ReceiveMessageAck(wire.GetID())
					return nil
				})
			}
			consumeOne(t, ns)
			actions := kube.Actions()
			if len(actions) != 1 || actions[0].GetVerb() != "get" || len(ns.checkpointACKs) != 0 {
				t.Fatalf("replay should only read its checkpoint: %v", actions)
			}
			if workload != nil {
				if got, err := pool.GetAckMessage(string(pod.UID)); err != nil || got != workload || pool.AckMessageQueue.Len() != 1 {
					t.Fatal("replay displaced the queued workload")
				}
			} else if pool.AckMessageQueue.Len() != 0 {
				t.Fatal("duplicate replay did not coalesce")
			}
		})
	}
}

func TestPodReadinessReplayDoesNotRollBackWorkload(t *testing.T) {
	for _, tc := range []struct {
		name string
		late bool
		op   string
	}{
		{"older update queued behind replay", false, model.UpdateOperation},
		{"older update after replay ACK", true, model.UpdateOperation},
		{"older insert after replay ACK", true, model.InsertOperation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns, conn, _ := newCheckpointSession(t, trackedDeleteRecord()) // confirmed RV 1
			pool := ns.nodeMessagePool
			pod := checkpointPod()
			pod.ResourceVersion = "3"
			pod.Spec.Containers = []corev1.Container{{Name: "streamd", Image: "streamd:v3"}}
			older := pod.DeepCopy()
			older.ResourceVersion = "2"
			older.Spec.Containers[0].Image = "streamd:v2"
			replay := PodReadinessReplay{Source: &testReadinessSource{pod}, Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID}
			pool.AckMessageQueue.Add(replay)
			enqueueOlder := func() {
				enqueueAckMessage(pool, onDemandMessage(tc.op, older.ResourceVersion, older))
			}
			var images []string
			conn.EXPECT().WriteMessageAsync(gomock.Any()).DoAndReturn(func(msg *model.Message) error {
				if msg.GetOperation() != model.DeleteOperation {
					images = append(images, msg.GetContent().(*corev1.Pod).Spec.Containers[0].Image)
				}
				ns.ReceiveMessageAck(msg.GetID())
				return nil
			}).AnyTimes()
			if !tc.late {
				enqueueOlder()
			}
			consumeOne(t, ns)
			if tc.late {
				enqueueOlder()
			}
			consumeOne(t, ns)
			if len(images) != 1 || images[0] != "streamd:v3" {
				t.Fatalf("expected only the latest replay, wire images: %v", images)
			}
			if len(ns.checkpointACKs) != 0 {
				t.Fatal("an obsolete version was queued for persistence")
			}
			newer := pod.DeepCopy()
			newer.ResourceVersion = "4"
			newer.Spec.Containers[0].Image = "streamd:v4"
			enqueueAckMessage(pool, onDemandMessage(model.UpdateOperation, "4", newer))
			consumeOne(t, ns)
			if len(images) != 2 || images[1] != "streamd:v4" || len(ns.checkpointACKs) != 1 {
				t.Fatalf("newer workload did not progress: %v", images)
			}
			enqueueAckMessage(pool, onDemandMessage(model.DeleteOperation, "5", newer))
			consumeOne(t, ns)
			if len(ns.checkpointDeletes) != 1 || len(ns.podReplayFloor) != 0 {
				t.Fatal("workload delete did not retire the replay guard")
			}
		})
	}
}

func TestPodReadinessReplayTimeoutStillFencesOldUpdate(t *testing.T) {
	ns, conn, _ := newCheckpointSession(t, trackedDeleteRecord())
	pod := checkpointPod()
	pod.ResourceVersion = "3"
	source := &testReadinessSource{pod}
	pool := ns.nodeMessagePool
	r := PodReadinessReplay{Source: source, Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID}
	pool.AckMessageQueue.Add(r)
	older := pod.DeepCopy()
	older.ResourceVersion = "2"
	enqueueAckMessage(pool, onDemandMessage(model.UpdateOperation, "2", older))
	conn.EXPECT().WriteMessageAsync(gomock.Any()).DoAndReturn(func(msg *model.Message) error {
		if msg.GetResourceVersion() != "3" {
			t.Fatalf("sent unexpected version %s", msg.GetResourceVersion())
		}
		return nil // Simulate a completed wire write with a lost ACK.
	}).Times(1)
	start := time.Now()
	consumeOne(t, ns)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("lost replay ACK blocked the sender for %v", elapsed)
	}
	consumeOne(t, ns)
	if len(ns.checkpointACKs) != 0 {
		t.Fatal("unexpected ACK persisted after timeout")
	}
}

func TestPodReplayFloorPreservesOpaqueVersionFallback(t *testing.T) {
	ns, conn, kube := newCheckpointSession(t)
	pod := checkpointPod()
	ns.podReplayFloor = map[string]uint64{string(pod.UID): 3}
	pod.ResourceVersion = "opaque"
	msg := onDemandMessage(model.UpdateOperation, pod.ResourceVersion, pod)
	enqueueAckMessage(ns.nodeMessagePool, msg)
	expectEdgeAck(t, ns, conn, msg)
	consumeOne(t, ns)
	if len(kube.Actions()) != 0 || len(ns.checkpointACKs) != 0 {
		t.Fatal("opaque update should remain untracked")
	}
}

// Mirror the unstructured decode used by the EdgeCore meta_v2 event path.
func assertReplayPodDecodes(t *testing.T, wire *model.Message, original *corev1.Pod) {
	t.Helper()
	if original.Kind != "" || original.APIVersion != "" {
		t.Fatal("replay modified the source Pod")
	}
	body, err := json.Marshal(wire.GetContent())
	if err != nil {
		t.Fatal(err)
	}
	var obj unstructured.Unstructured
	if err := runtime.DecodeInto(unstructured.UnstructuredJSONScheme, body, &obj); err != nil {
		t.Fatal(err)
	}
	if obj.GroupVersionKind() != corev1.SchemeGroupVersion.WithKind("Pod") || obj.GetUID() != original.UID || obj.GetResourceVersion() != original.ResourceVersion || obj.GetName() != original.Name || obj.GetNamespace() != original.Namespace {
		t.Fatal("invalid Pod replay envelope")
	}
}
