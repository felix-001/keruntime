/*
Copyright 2016 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

@CHANGELOG
KubeEdge Authors: To create mini-kubelet for edge deployment scenario,
This file is derived from K8S Kubelet code with reduced set of methods
Changes done are
1. Package edged got some functions from "k8s.io/kubernetes/pkg/kubelet/kubelet.go"
and made some variant
*/

package edged

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/golang/protobuf/jsonpb"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/component-base/featuregate"
	"k8s.io/klog/v2"
	kubeletserver "k8s.io/kubernetes/cmd/kubelet/app"
	kubeletoptions "k8s.io/kubernetes/cmd/kubelet/app/options"
	"k8s.io/kubernetes/pkg/kubelet"
	kubeletconfig "k8s.io/kubernetes/pkg/kubelet/apis/config"
	"k8s.io/kubernetes/pkg/kubelet/config"
	"k8s.io/kubernetes/pkg/kubelet/nodestatus"
	kubelettypes "k8s.io/kubernetes/pkg/kubelet/types"
	csiplugin "k8s.io/kubernetes/pkg/volume/csi"

	"github.com/kubeedge/beehive/pkg/core"
	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/common/constants"
	connect "github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	"github.com/kubeedge/kubeedge/edge/pkg/common/modules"
	"github.com/kubeedge/kubeedge/edge/pkg/common/util"
	edgedconfig "github.com/kubeedge/kubeedge/edge/pkg/edged/config"
	kubebridge "github.com/kubeedge/kubeedge/edge/pkg/edged/kubeclientbridge"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager"
	metaclient "github.com/kubeedge/kubeedge/edge/pkg/metamanager/client"
	"github.com/kubeedge/kubeedge/pkg/apis/componentconfig/edgecore/v1alpha2"
	"github.com/kubeedge/kubeedge/pkg/version"
)

// GetKubeletDeps returns a Dependencies suitable for lite kubelet being run.
type GetKubeletDeps func(
	s *kubeletoptions.KubeletServer,
	featureGate featuregate.FeatureGate) (*kubelet.Dependencies, error)

// RunLiteKubelet runs the specified lite kubelet with the given Dependencies.
type RunLiteKubelet func(
	ctx context.Context,
	s *kubeletoptions.KubeletServer,
	kubeDeps *kubelet.Dependencies,
	featureGate featuregate.FeatureGate) error

// DefaultKubeletDeps will only be changed when EdgeMark is enabled
var DefaultKubeletDeps GetKubeletDeps = kubeletserver.UnsecuredDependencies

// DefaultRunLiteKubelet will only be changed when EdgeMark is enabled
var DefaultRunLiteKubelet RunLiteKubelet = kubeletserver.Run

// edged is the main edged implementation.
type edged struct {
	enable        bool
	KubeletServer *kubeletoptions.KubeletServer
	KubeletDeps   *kubelet.Dependencies
	FeatureGate   featuregate.FeatureGate
	context       context.Context
	nodeName      string
	namespace     string
}

var _ core.Module = (*edged)(nil)

// Register register edged
func Register(e *v1alpha2.Edged) {
	edgedconfig.InitConfigure(e)
	edged, err := newEdged(e.Enable, e.HostnameOverride, e.RegisterNodeNamespace)
	if err != nil {
		klog.Errorf("init new edged error, %v", err)
		os.Exit(1)
	}
	core.Register(edged)
}

func (e *edged) Name() string {
	return modules.EdgedModuleName
}

func (e *edged) Group() string {
	return modules.EdgedGroup
}

// Enable indicates whether this module is enabled
func (e *edged) Enable() bool {
	return edgedconfig.Config.Enable
}

func (e *edged) Start() {
	klog.Info("Starting edged...")

	go func() {
		err := DefaultRunLiteKubelet(e.context, e.KubeletServer, e.KubeletDeps, e.FeatureGate)
		if err != nil {
			klog.Errorf("Start edged failed, err: %v", err)
			os.Exit(1)
		}
	}()
	e.syncPod(e.KubeletDeps.PodConfig)
}

// newEdged creates new edged object and initialises it
func newEdged(enable bool, nodeName, namespace string) (*edged, error) {
	var ed *edged
	var err error
	if !enable {
		return &edged{
			enable:    enable,
			nodeName:  nodeName,
			namespace: namespace,
		}, nil
	}

	var kubeletConfig kubeletconfig.KubeletConfiguration
	var kubeletFlags kubeletoptions.KubeletFlags
	err = edgedconfig.ConvertEdgedKubeletConfigurationToConfigKubeletConfiguration(edgedconfig.Config.TailoredKubeletConfig, &kubeletConfig, nil)
	if err != nil {
		klog.ErrorS(err, "Failed to convert kubelet config")
		return nil, fmt.Errorf("failed to construct kubelet configuration")
	}
	edgedconfig.ConvertConfigEdgedFlagToConfigKubeletFlag(&edgedconfig.Config.TailoredKubeletFlag, &kubeletFlags)
	// Set Kubelet RegisterNode Parameter in KubeletConfiguration.
	// The parameter `registerNode` has been migrated to Kubelet Configuration.
	// `registerNode` in KubeletFlag will be retained for next version(1.13), and removed in 1.14 and later.
	if !edgedconfig.Config.RegisterNode {
		kubeletConfig.RegisterNode = false
	}
	kubeletServer := kubeletoptions.KubeletServer{
		KubeletFlags:         kubeletFlags,
		KubeletConfiguration: kubeletConfig,
	}
	nodestatus.KubeletVersion = fmt.Sprintf("%s-kubeedge-%s", constants.CurrentSupportK8sVersion, version.Get())
	// use kubeletServer to construct the default KubeletDeps
	kubeletDeps, err := DefaultKubeletDeps(&kubeletServer, utilfeature.DefaultFeatureGate)
	if err != nil {
		klog.ErrorS(err, "Failed to construct kubelet dependencies")
		return nil, fmt.Errorf("failed to construct kubelet dependencies")
	}
	MakeKubeClientBridge(kubeletDeps)

	// source of all configuration
	kubeletDeps.PodConfig = config.NewPodConfig(config.PodConfigNotificationIncremental, kubeletDeps.Recorder)

	ed = &edged{
		enable:        true,
		context:       context.Background(),
		KubeletServer: &kubeletServer,
		KubeletDeps:   kubeletDeps,
		FeatureGate:   utilfeature.DefaultFeatureGate,
		nodeName:      nodeName,
		namespace:     namespace,
	}

	return ed, nil
}

// isSecretResource reports whether the message resource points at a Secret,
// e.g. "default/secret/s1" or "default/secret/s1/app/domain".
// Used by the delete-secret tracing logs.
func isSecretResource(resource string) bool {
	tokens := strings.Split(resource, "/")
	return len(tokens) >= 3 && tokens[1] == model.ResourceTypeSecret
}

func (e *edged) syncPod(podCfg *config.PodConfig) {
	time.Sleep(10 * time.Second)

	//when starting, send msg to metamanager once to get existing pods
	info := model.NewMessage("").BuildRouter(e.Name(), e.Group(), e.namespace+"/"+model.ResourceTypePod,
		model.QueryOperation)
	beehiveContext.Send(modules.MetaManagerModuleName, *info)
	// rawUpdateChan receives the update events from metamanager or edgecontroller
	rawUpdateChan := podCfg.Channel(beehiveContext.GetContext(), kubelettypes.ApiserverSource)
	restoredPodVerificationStarted := false
	for {
		select {
		case <-beehiveContext.Done():
			klog.Warning("Sync pod stop")
			return
		default:
		}
		result, err := beehiveContext.Receive(e.Name())
		if err != nil {
			klog.Errorf("failed to get pod: %v", err)
			continue
		}

		// Logged before ParseResourceEdge because native app resources use
		// 5 segments (ns/secret/name/app/domain) and would fail parsing.
		if result.GetOperation() == model.DeleteOperation && isSecretResource(result.GetResource()) {
			klog.InfoS("Edged received delete secret message",
				"resource", result.GetResource(),
				"messageID", result.GetID(),
				"source", result.GetSource())
		}

		_, resType, resID, err := util.ParseResourceEdge(result.GetResource(), result.GetOperation())
		if err != nil {
			klog.Errorf("failed to parse the Resource: %v", err)
			sendSyncDeleteError(result, err)
			continue
		}
		op := result.GetOperation()

		content, err := result.GetContentData()
		if err != nil {
			klog.Errorf("get message content data failed: %v", err)
			sendSyncDeleteError(result, err)
			continue
		}

		switch resType {
		case model.ResourceTypePod:
			klog.InfoS("Pod sync: Edged received message", "operation", op, "resource", result.GetResource(), "source", result.GetSource(), "messageID", result.GetID())
			if op == model.ResponseOperation && resID == "" && result.GetSource() == modules.MetaManagerModuleName {
				err := e.handlePodListFromMetaManager(content, rawUpdateChan)
				if err != nil {
					klog.Errorf("handle podList failed: %v", err)
					continue
				}
				podCfg.SetInitPodReady(true)
				if !restoredPodVerificationStarted {
					restoredPodVerificationStarted = true
					go e.verifyRestoredPods(content)
				}
			} else if op == model.ResponseOperation && resID == "" && result.GetSource() == metamanager.CloudControllerModel {
				err := e.handlePodListFromEdgeController(content, rawUpdateChan)
				if err != nil {
					klog.Errorf("handle podList failed: %v", err)
					continue
				}
				podCfg.SetInitPodReady(true)
			} else {
				_, isDeleteSnapshot := result.GetContent().(metamanager.PodDeleteSnapshot)
				if op == model.DeleteOperation && result.GetSource() == modules.MetaManagerModuleName && isDeleteSnapshot {
					klog.InfoS("Received pod delete snapshot from MetaManager", "resource", result.GetResource(), "messageID", result.GetID())
					err = e.handlePodListFromMetaManager(content, rawUpdateChan)
				} else {
					err = e.handlePod(op, content, rawUpdateChan)
				}
				if err != nil {
					klog.Errorf("handle pod failed: %v", err)
					sendSyncDeleteError(result, err)
					continue
				}
				if op == model.DeleteOperation && result.IsSync() {
					beehiveContext.SendResp(*result.NewRespByMessage(&result, "OK"))
				}
			}
		case constants.CSIResourceTypeVolume:
			klog.Infof("volume operation type: %s", op)
			res, err := e.handleVolume(op, content)
			if err != nil {
				klog.Errorf("handle volume failed: %v", err)
			} else {
				resp := result.NewRespByMessage(&result, res)
				beehiveContext.SendResp(*resp)
			}
		default:
			if op == model.DeleteOperation && resType == model.ResourceTypeSecret {
				klog.InfoS("Edged ignored delete secret message, secret state is owned by MetaManager",
					"resource", result.GetResource(),
					"messageID", result.GetID())
				continue
			}
			klog.Errorf("resType is not pod or configmap or secret or volume: resType is %s", resType)
			continue
		}
	}
}

// MakeKubeClientBridge make kubeclient bridge to replace kubeclient with metaclient
func MakeKubeClientBridge(kubeletDeps *kubelet.Dependencies) {
	client := kubebridge.NewSimpleClientset(metaclient.New())

	kubeletDeps.KubeClient = client
	kubeletDeps.EventClient = nil
	kubeletDeps.HeartbeatClient = client
}

func (e *edged) handlePod(op string, content []byte, updatesChan chan<- interface{}) (err error) {
	var pod v1.Pod
	err = json.Unmarshal(content, &pod)
	if err != nil {
		return err
	}

	if op == model.DeleteOperation && reflect.DeepEqual(pod.Spec, v1.PodSpec{}) {
		return fmt.Errorf("metadata-only pod delete requires a pod snapshot")
	}

	var pods []*v1.Pod
	pods = append(pods, &pod)

	var info *model.Message
	if filterPodByNodeName(&pod, e.nodeName) {
		labels := pods[0].ObjectMeta.Labels
		appType, appName := "", ""
		if labels != nil {
			if val, ok := labels[constants.AppType]; ok {
				appType = val
			}
			if val, ok := labels[constants.AppName]; ok {
				appName = val
			}
		}
		if appType == constants.Native && appName != "" {
			switch op {
			case model.InsertOperation:
				klog.V(4).InfoS("Receive message of adding new pods", "pods", klog.KObjs(pods))
			case model.UpdateOperation:
				klog.V(4).InfoS("Receive message of updating pods", "pods", klog.KObjs(pods))
			case model.DeleteOperation:
				klog.V(4).InfoS("Receive message of deleting pods", "pods", klog.KObjs(pods))
			}
			info = model.NewMessage("").BuildRouter(e.Name(), e.Group(), e.namespace+"/"+model.ResourceTypePod,
				op).FillBody(*pods[0])
			if info != nil {
				beehiveContext.Send(modules.AppsdModuleName, *info)
			}
		}
		updates := &kubelettypes.PodUpdate{Op: kubelettypes.UPDATE, Pods: pods, Source: kubelettypes.ApiserverSource}
		updatesChan <- *updates
	}

	return nil
}

func (e *edged) handlePodListFromMetaManager(content []byte, updatesChan chan<- interface{}) (err error) {
	var lists []string
	err = json.Unmarshal(content, &lists)
	if err != nil {
		return err
	}

	var pods []*v1.Pod

	for _, list := range lists {
		var pod v1.Pod
		err = json.Unmarshal([]byte(list), &pod)
		if err != nil {
			return err
		}

		if filterPodByNodeName(&pod, e.nodeName) {
			pods = append(pods, &pod)
		}
	}

	klog.InfoS("Received pod list from MetaManager before kubelet SET",
		"node", e.nodeName,
		"databasePodCount", len(lists),
		"setPodCount", len(pods))
	klog.V(4).InfoS("Pod list from MetaManager before kubelet SET",
		"node", e.nodeName,
		"setPods", klog.KObjs(pods))

	updates := &kubelettypes.PodUpdate{Op: kubelettypes.SET, Pods: pods, Source: kubelettypes.ApiserverSource}
	updatesChan <- *updates

	return nil
}

var (
	restoredPodVerifyInitialBackoff      = 5 * time.Second
	restoredPodVerifyMaxBackoff          = 60 * time.Second
	restoredPodVerifyDisconnectedBackoff = 5 * time.Second
	restoredPodVerifyMaxAttempts         = 10
)

func sendSyncDeleteError(result model.Message, err error) {
	if result.GetOperation() != model.DeleteOperation || !result.IsSync() {
		return
	}
	errResp := model.NewMessage(result.GetID()).
		SetRoute(modules.EdgedModuleName, result.GetGroup()).
		SetResourceOperation(result.GetResource(), model.ResponseErrorOperation).
		SetType(result.GetType()).
		FillBody(err.Error())
	beehiveContext.SendResp(*errResp)
}

func (e *edged) verifyRestoredPods(content []byte) {
	var lists []string
	if err := json.Unmarshal(content, &lists); err != nil {
		klog.Errorf("Failed to decode restored pods for verification: %v", err)
		return
	}
	var pending []v1.Pod
	for _, data := range lists {
		var pod v1.Pod
		if err := json.Unmarshal([]byte(data), &pod); err != nil {
			klog.Errorf("Failed to decode restored pod for verification: %v", err)
			continue
		}
		if !filterPodByNodeName(&pod, e.nodeName) || pod.UID == "" {
			continue
		}
		pending = append(pending, pod)
	}
	client := metaclient.New()
	verifyRestoredPodsLoop(
		pending,
		beehiveContext.Done(),
		connect.IsConnected,
		func(namespace, name string) (*v1.Pod, error) {
			return client.Pods(namespace).Get(name)
		},
		func(namespace, name string, patch []byte) (*v1.Pod, error) {
			return client.Pods(namespace).Patch(name, patch)
		},
	)
}

func verifyRestoredPodsLoop(
	pending []v1.Pod,
	stop <-chan struct{},
	isConnected func() bool,
	getLocalPod func(namespace, name string) (*v1.Pod, error),
	patchPod func(namespace, name string, patch []byte) (*v1.Pod, error),
) {
	if len(pending) == 0 {
		return
	}
	backoff := restoredPodVerifyInitialBackoff
	attempts := 0
	for len(pending) > 0 {
		select {
		case <-stop:
			return
		default:
		}
		if !isConnected() {
			if !waitWithStop(restoredPodVerifyDisconnectedBackoff, stop) {
				return
			}
			continue
		}
		remaining := pending[:0]
		disconnected := false
		for index := range pending {
			select {
			case <-stop:
				return
			default:
			}
			if !isConnected() {
				remaining = append(remaining, pending[index:]...)
				disconnected = true
				break
			}
			pod := &pending[index]
			if isRestoredPodGoneLocally(pod, getLocalPod) {
				klog.InfoS("Skipping restored pod verification because local pod is already gone or replaced", "pod", klog.KObj(pod), "podUID", pod.UID)
				continue
			}
			if !verifyRestoredPod(pod, func(name string, patch []byte) (*v1.Pod, error) {
				return patchPod(pod.Namespace, name, patch)
			}) {
				remaining = append(remaining, *pod)
			}
		}
		pending = remaining
		if len(pending) == 0 {
			return
		}
		if disconnected {
			if !waitWithStop(restoredPodVerifyDisconnectedBackoff, stop) {
				return
			}
			continue
		}
		attempts++
		if restoredPodVerifyMaxAttempts > 0 && attempts >= restoredPodVerifyMaxAttempts {
			klog.Warningf("Stopping restored pod verification after %d failed attempts with %d pods remaining", attempts, len(pending))
			return
		}
		if !waitWithStop(backoff, stop) {
			return
		}
		backoff *= 2
		if restoredPodVerifyMaxBackoff > 0 && backoff > restoredPodVerifyMaxBackoff {
			backoff = restoredPodVerifyMaxBackoff
		}
	}
}

func waitWithStop(delay time.Duration, stop <-chan struct{}) bool {
	if delay <= 0 {
		select {
		case <-stop:
			return false
		default:
			return true
		}
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}

func isRestoredPodGoneLocally(pod *v1.Pod, getLocalPod func(namespace, name string) (*v1.Pod, error)) bool {
	if getLocalPod == nil {
		return false
	}
	localPod, err := getLocalPod(pod.Namespace, pod.Name)
	if apierrors.IsNotFound(err) {
		return true
	}
	if err == nil && localPod != nil && localPod.UID != pod.UID {
		return true
	}
	return false
}

func verifyRestoredPod(pod *v1.Pod, patchPod func(string, []byte) (*v1.Pod, error)) bool {
	patch, err := json.Marshal(map[string]interface{}{"metadata": map[string]interface{}{"uid": pod.UID}})
	if err != nil {
		return false
	}
	klog.InfoS("Verifying restored pod with UID-only PATCH", "pod", klog.KObj(pod), "podUID", pod.UID)
	_, err = patchPod(pod.Name, patch)
	if err == nil {
		return true
	}
	if statusErr, ok := err.(*apierrors.StatusError); ok {
		if metamanager.IsPodPatchNotFoundStatus(&statusErr.ErrStatus, pod.Name) ||
			metamanager.IsPodPatchUIDMismatchStatus(&statusErr.ErrStatus, pod.Name) {
			return true
		}
	}
	klog.ErrorS(err, "Restored pod verification failed", "pod", klog.KObj(pod), "podUID", pod.UID)
	return false
}

func (e *edged) handlePodListFromEdgeController(content []byte, updatesChan chan<- interface{}) (err error) {
	var podLists []v1.Pod
	var pods []*v1.Pod
	if err := json.Unmarshal(content, &podLists); err != nil {
		return err
	}

	for _, pod := range podLists {
		if filterPodByNodeName(&pod, e.nodeName) {
			pods = append(pods, &pod)
		}
	}
	updates := &kubelettypes.PodUpdate{Op: kubelettypes.SET, Pods: pods, Source: kubelettypes.ApiserverSource}
	updatesChan <- *updates

	return nil
}

func (e *edged) handleVolume(op string, content []byte) (interface{}, error) {
	switch op {
	case constants.CSIOperationTypeCreateVolume:
		return e.createVolume(content)
	case constants.CSIOperationTypeDeleteVolume:
		return e.deleteVolume(content)
	case constants.CSIOperationTypeControllerPublishVolume:
		return e.controllerPublishVolume(content)
	case constants.CSIOperationTypeControllerUnpublishVolume:
		return e.controllerUnpublishVolume(content)
	}
	return nil, nil
}

func (e *edged) createVolume(content []byte) (interface{}, error) {
	req := &csi.CreateVolumeRequest{}
	err := jsonpb.Unmarshal(bytes.NewReader(content), req)
	if err != nil {
		klog.Errorf("unmarshal create volume req error: %v", err)
		return nil, err
	}

	klog.V(4).Infof("start create volume: %s", req.Name)
	ctl := csiplugin.NewController()
	res, err := ctl.CreateVolume(req)
	if err != nil {
		klog.Errorf("create volume error: %v", err)
		return nil, err
	}
	klog.V(4).Infof("end create volume: %s result: %v", req.Name, res)
	return res, nil
}

func (e *edged) deleteVolume(content []byte) (interface{}, error) {
	req := &csi.DeleteVolumeRequest{}
	err := jsonpb.Unmarshal(bytes.NewReader(content), req)
	if err != nil {
		klog.Errorf("unmarshal delete volume req error: %v", err)
		return nil, err
	}
	klog.V(4).Infof("start delete volume: %s", req.VolumeId)
	ctl := csiplugin.NewController()
	res, err := ctl.DeleteVolume(req)
	if err != nil {
		klog.Errorf("delete volume error: %v", err)
		return nil, err
	}
	klog.V(4).Infof("end delete volume: %s result: %v", req.VolumeId, res)
	return res, nil
}

func (e *edged) controllerPublishVolume(content []byte) (interface{}, error) {
	req := &csi.ControllerPublishVolumeRequest{}
	err := jsonpb.Unmarshal(bytes.NewReader(content), req)
	if err != nil {
		klog.Errorf("unmarshal controller publish volume req error: %v", err)
		return nil, err
	}
	klog.V(4).Infof("start controller publish volume: %s", req.VolumeId)
	ctl := csiplugin.NewController()
	res, err := ctl.ControllerPublishVolume(req)
	if err != nil {
		klog.Errorf("controller publish volume error: %v", err)
		return nil, err
	}
	klog.V(4).Infof("end controller publish volume:: %s result: %v", req.VolumeId, res)
	return res, nil
}

func (e *edged) controllerUnpublishVolume(content []byte) (interface{}, error) {
	req := &csi.ControllerUnpublishVolumeRequest{}
	err := jsonpb.Unmarshal(bytes.NewReader(content), req)
	if err != nil {
		klog.Errorf("unmarshal controller publish volume req error: %v", err)
		return nil, err
	}
	klog.V(4).Infof("start controller unpublish volume: %s", req.VolumeId)
	ctl := csiplugin.NewController()
	res, err := ctl.ControllerUnpublishVolume(req)
	if err != nil {
		klog.Errorf("controller unpublish volume error: %v", err)
		return nil, err
	}
	klog.V(4).Infof("end controller unpublish volume:: %s result: %v", req.VolumeId, res)
	return res, nil
}

func filterPodByNodeName(pod *v1.Pod, nodeName string) bool {
	return pod.Spec.NodeName == nodeName
}
