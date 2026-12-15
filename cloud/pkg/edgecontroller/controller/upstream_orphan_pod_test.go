package controller

import (
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	kt "k8s.io/client-go/testing"

	"github.com/kubeedge/beehive/pkg/core/model"
	edgeapi "github.com/kubeedge/kubeedge/common/types"
)

func TestOrphanPodDeleteUsesReportedUID(t *testing.T) {
	status := *model.NewMessage("").BuildRouter("", "", "node/edge-1/default/podstatus", model.UpdateOperation)
	reported := edgeapi.PodStatusRequest{Name: "streamd", UID: "old-pod"}
	del, err := orphanPodDelete(status, "default", reported)
	if err != nil {
		t.Fatal(err)
	}
	pod, ok := del.Content.(*v1.Pod)
	if !ok || pod.UID != reported.UID || pod.Name != "streamd" || pod.Namespace != "default" ||
		del.GetOperation() != model.DeleteOperation || del.GetResource() != "node/edge-1/default/pod/streamd" {
		t.Fatalf("wrong downstream delete: %v", del)
	}
	reported.UID = ""
	if del, err = orphanPodDelete(status, "default", reported); err == nil || del != nil {
		t.Fatal("missing UID allowed name-only delete")
	}
}

func TestTerminatedPodDeleteRequiresUID(t *testing.T) {
	pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "streamd", UID: "old-pod"}}
	kube := fake.NewSimpleClientset(pod)
	uc := &UpstreamController{kubeClient: kube}
	if err := uc.deleteTerminatedPod(pod); err != nil {
		t.Fatal(err)
	}
	action := kube.Actions()[0].(kt.DeleteAction)
	opts := action.GetDeleteOptions()
	if action.GetName() != pod.Name || action.GetNamespace() != pod.Namespace ||
		opts.Preconditions == nil || opts.Preconditions.UID == nil || *opts.Preconditions.UID != pod.UID ||
		opts.GracePeriodSeconds == nil || *opts.GracePeriodSeconds != 0 {
		t.Fatalf("unsafe terminal Pod deletion: %#v", action)
	}
	pod.UID = ""
	if err := uc.deleteTerminatedPod(pod); err == nil || len(kube.Actions()) != 1 {
		t.Fatal("issued a name-only delete")
	}
}
