# CloudCore 补发离线期间的 Pod 终止更新

节点离线时，CloudCore 可能没有把携带 `deletionTimestamp` 的 Pod 更新交给 EdgeCore。
启用补偿后，节点重连且 Ready、在线节点恢复 Ready，或周期扫描时，持有该会话的 CloudCore
会检查该节点的删除中 Pod。就绪补偿仍然跳过这些 Pod。

## 灰度配置

`modules.cloudHub.terminatingPodReplayNodeSelector` 是 Kubernetes 节点标签选择器。
省略或设为空字符串时关闭补偿。以下片段仅选择带指定标签的节点。使用前核对选择范围，
排空业务并确认有能力接替旧实例。选择器只判断节点标签，不检测流量。

```yaml
modules:
  cloudHub:
    objectSyncOnDemand: true
    objectSyncNamespace: default
    terminatingPodReplayNodeSelector: "ops.example.com/termination-replay=canary"
  edgeController:
    enable: true
  syncController:
    enable: false
  dynamicController:
    enable: false
```

该功能需要 CloudHub、EdgeController 和指定命名空间的按需模式。
所有持有灰度节点会话的副本都应使用一致的配置，CloudCore 服务账号需要读取目标 Pod 的权限。
单独修改标签不会立即触发重放。节点重新连接、恢复 Ready 或启用的周期扫描都会复查标签。
选择器覆盖指定命名空间内该节点的**所有**删除中 Pod，包括宽限期已经过去的实例。
关闭补偿并重新加载进程配置可停止后续重放。已交付的终止更新无法撤回。

## 行为与边界

- 在共享 Pod informer 上为删除中 Pod 建立独立的按节点索引。定时器协程串行遍历索引，
  不占用就绪补偿工作队列，与事件补偿共享每副本每秒 25 条、突发 5 条的入队预算。
  每轮结束后默认等待 5 分钟再加最多 20% 随机延迟。`CLOUDHUB_TERMINATION_REPLAY_INTERVAL`
  可设为 `1m` 到 `24h`，非法值回退到 `5m`，`0` 仅禁用周期扫描。
- 每次尝试都按名称向 API Server 读取当前 Pod，核对命名空间、名称、UID、节点和删除标记，
  并复查节点标签、Ready 和本机会话。遇到 404、同名替换、会话切换或更高版本的待发消息时跳过。
- 使用独立队列键，在原有有序发送路径中发送完整的 Pod Update。保留原删除时间、宽限期和
  preStop 定义。已过期的宽限期不会重置，请按实例可能立即退出评估风险。
- 单次 GET 和 ACK 等待分别限制为 500 毫秒，暂时性读取失败或 ACK 超时最多重试两次。
  每次重试重新检查身份。重试耗尽后等待下一次重连、Ready 恢复或周期扫描。
  补偿不创建、更新或清理 ObjectSync。旧 Pod 回报终态后，云端最后一步删除要求 UID 匹配。

## 实验环境验收

1. 在选中节点和未选中节点上各运行一个带有可观察 preStop 的测试 Pod，记录 UID 和容器 ID。
2. 让测试节点与 CloudCore 断开并保持容器运行。在离线期间对测试 Pod 发起正常优雅删除。
   确认 Pod 对象仍在且包含删除时间。恢复连接，可以连接另一台 CloudCore 副本。
3. 核对选中节点的 `Terminating Pod replay` 日志。按节点和 UID 对照资源版本、尝试次数和 ACK。
   未选中节点不会触发此补偿。原有实时下发和其他控制器行为保持不变。
4. 分别验证 EdgeCore 收到终止状态、preStop 实际执行情况、原 UID 的容器退出、云端原 UID 消失。
   若由 DaemonSet 管理，再核对新 UID、Ready 和业务探测，确认没有旧实例同时运行。
5. 监控指标 `KeRuntime_CloudHub_terminating_pod_online` 和
  `KeRuntime_CloudHub_terminating_pod_deadline_seconds`，并加载
  `build/cloud/termination.rules.yml` 中的告警规则。
  同时监控计数器 `KeRuntime_CloudHub_objectsync_delivery_events_total` 的 `result` 标签。
   `pod_termination_replay_ack` 只表示消息收到确认。另有 `pod_termination_replay_skipped`、
   `pod_termination_replay_lookup_failed` 和 `pod_termination_replay_ack_timeout`。
   如 ACK 后旧容器仍在、出现重复实例或业务探测异常，暂停扩大范围并核查边端日志。
