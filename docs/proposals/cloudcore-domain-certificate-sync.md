# CloudCore native domain certificate sync

Native domain certificates can fan out to every edge node. Tracking each
successful push as an ObjectSync creates one Kubernetes object per node and
certificate. The opt-in certificate stream instead records **one entry per
historical certificate route**, grouped into ConfigMap shards, plus one
last-admitted route slot per registered source. Sessions remember a scan cursor
and a bounded retry set, not per-node certificate checkpoints. Certificate
material remains in the Kubernetes Secret. The catalog stores route metadata
and the source UID for the last admitted route, never old key material.

## Enablement and scope

Use a dedicated, existing namespace for the route catalog. All CloudCore
replicas serving the same set of nodes must use the same catalog namespace,
source allowlist, route limit and node key pins:

```yaml
modules:
  cloudHub:
    domainCertificateSyncNamespace: kubeedge-certsync
    domainCertificateSyncSourceNamespaces: [appsd-certificates]
    domainCertificateSyncMaxRoutes: 10000
    domainCertificateSyncMessagesPerSecond: 1000
    domainCertificateSyncBurst: 100
  dynamicController:
    enable: false
```

Omit `domainCertificateSyncNamespace` (or set it to an empty string) and
clear the source list and node key pins to use legacy sync. Enable CloudHub and WebSocket, and disable QUIC: the bundled
QUIC transport cannot authenticate the client certificate for this stream.
DynamicController must also be disabled. Its edge-facing MetaServer API
forwards Kubernetes operations as CloudCore, including writes and reads that
could bypass the managed Secret restrictions. CloudCore rejects configurations
that enable both. Leave certificate sync disabled where QUIC or
DynamicController is required. Both the catalog namespace
and source namespaces must be DNS-1123 labels; the source list must be nonempty
and must not contain duplicates. The catalog and source namespaces must
be distinct from each other and from the CloudHub state namespace, even
when the latter defaults to `kubeedge`. `domainCertificateSyncMaxRoutes` must be `0`
(use the default of 10000) or at least 32. Set the same fields under
`cloudCore.modules.cloudHub` in Helm values. CloudCore uses the shared
cluster-wide Secret informer, so it needs cluster-wide Secret `list/watch`
and `get` on the allowlisted source Secrets. Do not restrict Secret
`list/watch` to the allowlist or the shared informer and legacy Secret
delivery will fail. CloudCore also needs `list/watch` on Nodes and
`get/list/create/update` on ConfigMaps in each configured internal namespace
(the certificate catalog and the legacy broadcast journal). The standard
CloudCore role already includes these privileges. Use an existing dedicated
namespace for each and restrict ConfigMap writes there to CloudCore and
trusted operators. Treat catalog writes as control-plane access. An invalid shard can stop new
rotations or revocations. A well-formed but incorrect history or binding can
also affect revocation, especially after a restart when there is no trusted
in-memory snapshot. The chart does not create the namespace or narrow the standard
CloudCore role. Legacy watch, replay and query exclude internal ConfigMaps in
either configured namespace (`domainCertificateSyncNamespace` or
`legacyBroadcastCertificateJournalNamespace`). An internal ConfigMap has both
the `kubeedge-certsync-routes-` name prefix and a `certsync.kubeedge.io/catalog`
label of `routes-v1` or `bindings-v1`. The journal namespace exclusion applies
even when the dedicated certificate stream is disabled.
The catalog contains route metadata, not private keys.

This mode is for **dedicated AppSD domain certificate Secrets**: `configType` is
`native`, and both `appName` and `domain` are non-empty. The stream requires a nonempty
AppSD `cert`/`key` pair, or a `kubernetes.io/tls` Secret with nonempty
`tls.crt`/`tls.key`. It sends only these payload keys and AppSD expiration
fields. Standard TLS keys are also emitted as `cert`/`key` for existing AppSD
readers when that pair is missing or incomplete. A malformed payload with
matching labels is not sent on either path. For the same Secret UID and
recipient scope, an incomplete rotation retains the last admitted suffix
without replaying old private key bytes. Actual deletion, replacement or
recipient scope changes still revoke the old routes. Restrict Secret create, update and patch in these
namespaces to trusted certificate producers. `nodeName` absent means
all eligible connected edge nodes. A non-empty `nodeName` limits updates to
that node and requires the client key binding described below. An explicitly
empty `nodeName` targets no node. These Secrets are pushed to the existing AppSD cache
and no longer served through the legacy edge Secret query. Audit this label set
inside the allowlisted namespaces before enabling; do not use it for Secrets
that also need to be mounted by Pods or queried through the legacy path. Secrets
outside the allowlist and ordinary Secrets, ConfigMaps and Pods
remain on their legacy paths. Neither EdgeCore nor AppSD needs an upgrade.

The managed stream requires a valid client-auth certificate from the CloudCore
CA and an existing Kubernetes Node with the edge role label. Only updates
carrying keys also require `Ready=True`. Authenticated NotReady/Unknown nodes
still receive revocations. When a node becomes Ready on the same connection,
CloudHub resumes the withheld updates without replaying every unchanged source.
These readiness and role checks do not change connection admission.
Admission for pinned names is described below.

CloudHub must receive the client certificate on its own TLS connection. Use
TLS passthrough if a proxy stands in front of it. Terminating TLS before
CloudHub without passing the original TLS connection can leave edges connected
but without managed updates or deletes. CloudHub closes an established managed session after its verified client
certificate expires so EdgeCore can reconnect with its renewed credential.
The HTTPS renewal proof described in [edge authentication](edge-authentication.md)
applies to issuance only. The managed WebSocket stream still verifies the
TLS client certificate directly. After renewal or CA rotation, verify that
the edge reconnects successfully.
Deleting or de-labeling a Node also blocks remote revocation delivery. Revoke
while it is still enrolled and authenticated, or clear cached key material
on the retired edge.
Watch `KeRuntime_CloudHub_domain_certificate_blocked_sessions` by `reason` for
missing or unverified certificates, expired certificates, ineligible nodes, and
NotReady nodes. Catalog health can still be healthy when delivery is blocked.

### Node-bound directed delivery

By default the stream withholds directed certificate updates. A CloudHub CA
certificate alone authorizes only broadcast updates, subject to the checks
above. Its CSR-controlled subject is not proof of a node or project identity.

For each node that needs directed updates, put the SHA-256 fingerprint of that
node's TLS client public key (DER SubjectPublicKeyInfo, lowercase hex without a
prefix) in `domainCertificateSyncNodeKeyPins` under `modules.cloudHub`. Use
the same map under `cloudCore.modules.cloudHub` in Helm values. Obtain the
public certificate through trusted provisioning or inventory, not via an
unverified connection claiming that node name. For a known certificate file,
the last command prints the fingerprint to copy:

```sh
openssl x509 -in edge.crt -pubkey -noout |
  openssl pkey -pubin -outform DER |
  openssl dgst -sha256
```

A connection claiming a pinned node name must present a currently valid client
certificate from the CloudHub CA with one of the configured keys. A mismatch
is rejected before it can replace the node's session. Keys must be unique to
each node. Treat the pin map as trusted CloudCore configuration and deploy the
same version on all replicas before enabling directed sources. This binds the
node name, not a project ID, and does not change broadcast confidentiality.

Updated EdgeCore retries with the provisioned key when CloudCore
requires a pinned key. Token enrollment also requires a matching CSR.
Upgrade both components for this behavior. For a planned key change, add the next key on all CloudCore
replicas before the edge switches, then remove the old key after verifying
reconnect. Do not obtain new pins from self-reported node identities. Without
a matching pin, unconfigured nodes still get eligible broadcasts and
key-free tombstones, but never directed private-key updates. This does not
erase keys already on edges from earlier delivery. Watch
`KeRuntime_CloudHub_domain_certificate_node_binding_rejections_total` with
`action=connection` or `action=directed_update` for binding failures.

## Delivery and recovery

CloudCore persists each route before publishing a delivery plan, then sends
updates and exact-key deletions over the existing edge connection protocol. It
requires ACKs within each source; a missing ACK backs off only that source
and lets other sources proceed. Each connection retains up to 32 active retry
sources. When the set fills or a source exhausts five attempts, CloudCore logs
that background repair was scheduled. After 64 sources the primary scan
rechecks authorization and the current
plan and resumes promptly when it has more work. The idle poll interval does
not cap the replay rate. Repair starts after one minute and
revisits up to eight sources per poll in the affected source and revision
ranges, which can include already applied sources. Repair is capped at 5%
of the configured replica rate and counts against the delivery budget. With
a burst above one, tombstones have a separate 10% rate and at least one
burst slot that other sessions' update replay cannot consume. Repair does not forget pending revocations. Operations on the same source
remain ordered. A new connection replays current certificates and retired keys
for that node, even after an EdgeCore restart or redeployment. Retired keys
are retained without a TTL: a removed key might still be present on an edge
that has been offline for an arbitrary duration. A same-key replacement wins
over an older deletion, and changing a route retires the old exact suffix.
When a live source still applies to the same node, old suffix deletions clear
only legacy keys. They do not touch the shared `meta_v2` namespace/name row
even if the live update is delayed or withheld. If the source is fully
revoked on that node and has no unmanaged replacement, deletions also clear
that row. Unmanaged replacements at historical names trigger refresh. A
pending typed delete is also downgraded to a legacy-only delete if the shared
Secret cache has already observed such a replacement before the write.
This is eventual reconciliation, not a cross-connection write fence. An ACK
confirms edge metadata handling, not application reload.

The catalog scales with active and historical **distinct routes**, and is shared
across CloudCore replicas. A new connection replays all applicable historical
deletes as well as current certificates. For a reconnect wave, estimate
`M_i` as the applicable deletes and updates for node `i` (broadcast
history counts for every node). Count one send for each distinct retired
suffix after per-source deduplication. Two optimistic lower bounds are
`sum(M_i) / available_messages_per_second` per CloudCore replica and
`max(M_i * effective_ACK_time_i)` across its nodes, since each session has
one certificate message in flight. Take the larger bound and allow headroom
for other sends, failures, and edge database work. For example, 1,000 nodes
reconnecting to one replica, each with 5,000 applicable historical deletes,
generate about 5 million messages. At 1,000 messages/s that is at least
83 minutes for the replica. At 50 ms per ACK a single node needs at least
4 minutes for this history even without competition for tokens. Use observed
ACK times and history counts to size canary batches. Replay intentionally has
no TTL, compression, or window of parallel writes across sources yet.

The admission quota counts routes from the current source allowlist and is
divided across 32 hash buckets, so a bucket can fill before reaching the total. When a
bucket is full, new routes in that bucket are withheld. If the configured limit
is lowered so that any bucket's existing history exceeds its new share,
**all** new routes are withheld until the limit is raised above the existing
usage in each bucket. An already registered route can still update its key
data or be revoked. Changing `appName` or `domain` needs a new route slot
unless that exact route was registered before. If quota blocks a relabel with
the same Secret UID and unchanged recipient scope, the last admitted suffix
and its shared `meta_v2` row are left alone. CloudCore does not send the blocked
update or replay any old private key. Old keys stay usable only where already
cached, subject to their usual validity. Once the route is admitted, snapshots
retire the old suffix and send the new key. Deletion, replacing the Secret UID,
and changing recipient scope still retire the old routes even at quota.

The last admitted route is persisted before use so replicas agree which
suffix to leave alone. If upgrading from a catalog without these checkpoints,
allow a successful refresh with the current routes before attempting relabels.
Without a known active route CloudCore cannot preserve any particular old
suffix. To migrate without changing a serving Secret in place, create the new
Secret under a different name, verify it was delivered, then remove the old
one. Keep writes to allowlisted source namespaces and the catalog restricted
to trusted producers. Do not change the quota or allowlist
independently on different replicas.

CloudHub admits connections while the certificate catalog initializes or is
unhealthy. Existing non-certificate traffic still follows its normal path; new
managed certificate routes are withheld until a valid plan is published. Watch
`KeRuntime_CloudHub_domain_certificate_catalog_healthy` (`-2` CloudHub disabled,
`-1` certificate sync disabled, `0` initializing/degraded, `1` healthy) and
the catalog error logs. After startup a failed refresh retains safe tombstones from the last valid plan, but pauses
key delivery until a successful refresh. Live keys also must match the
informer-observed Secret at send time. Quota-only rejections do not pause
delivery for previously admitted routes. The catalog uses most-recent,
paginated lists and reads only metadata and changed ConfigMaps after its
initial read. If the catalog and observed sources are unchanged, a stable
replica skips source reconciliation. Changed catalogs still rebuild the
validated indexes and check for lost history. Initial and large reconciliations list complete Secret objects
with `configType=native`, including native Secrets not managed by certificate
sync. Unmatched known names use targeted full GETs
for small sets or a paged metadata-only LIST for larger sets. The latter does
not return Secret `.data`. Stable quota rejections reuse confirmed metadata,
not Secret bodies, until the observed Secret or applicable catalog state changes.
Check the namespace, access, quota and shard integrity before restarting
affected CloudCore replicas.

Treat catalog ConfigMaps as persistent control-plane data. Back them up and
restore missing/corrupted shards from a trusted backup; never recreate them as
empty to clear the alarm. A running replica rejects loss of routes seen in its
previous snapshot. After restart it can validate shard format and continuity,
but cannot detect every missing shard (e.g. loss of an entire bucket or its
last page); compare the catalog against backup if loss is suspected. Removing a
namespace from the allowlist does not erase its history; it returns that
namespace to the legacy path. Do not prune historical routes without proof that
no edge cache can still hold the old keys, even if a Node object was removed.

## Rollout and legacy ObjectSync cleanup

Upgrading changes connection reporting even with certificate sync disabled.
A reconnect that replaces an existing session does not consume an additional
node slot. Each session owns its message pool. Downstream messages arriving
without a current local session are dropped with a warning instead of
creating an orphan queue. A transport read failure now ends only the session
attached to that connection, not a replacement for the same node.
EdgeController reports no connection events when disabled. HTTP status reports start in order for each node within a replica
and use a 30-second deadline. Lifecycle events go directly to a dedicated
reporting queue, so upstream message backpressure does not delay session start
or replacement. Above the shared `edgeController.buffer.reportNode` backlog
threshold, unstarted reports for the same node can be coalesced to the latest
state. A processed connect
triggers the legacy ConfigMap and Secret snapshots independently of the HTTP
result. This does not order the snapshot goroutines, reports from different
CloudCore replicas, or remote effects after a timeout.

1. Audit certificate labels, dedicated usage, namespace/RBAC and existing
   reconciliation health. Existing ObjectSync caches still need to list the
   old objects at CloudCore startup with the default settings; the certificate
   feature itself does not solve that startup bottleneck. Validate the chosen
   build and available API capacity first.
2. Roll the binary with the feature disabled, then validate the enabled path
   with isolated test nodes or a controlled canary. Keep production nodes from
   moving between enabled and legacy replicas during the cutover: a legacy
   replica can resend out-of-scope Secrets and recreate ObjectSync records.
   Do not disable the feature while continuing managed route changes unless
   the legacy behavior is acceptable. Keep the catalog when rolling back.
3. Test with an existing EdgeCore database: disconnect a node, rotate and
   delete a certificate, and reconnect it to a different CloudCore. Verify
   lookup via AppSD, reassignment, and same-name replacement. Also verify that
   ordinary Secret delivery still works and managed pushes create no new
   ObjectSyncs.
4. This feature deliberately does **not** bulk-delete legacy ObjectSyncs.
   After the cutover, inventory them with pagination and clean up only
   positively identified records, with a dry run, throttling and UID/resource
   version preconditions. A live Secret must match namespace, name and UID
   for automated attribution. An orphan ObjectSync does not record the
   app/domain suffix: if a certificate was deleted or relabeled before
   registration, recover its old route from trusted inventory or verify the
   affected edge caches before retiring the legacy record. Never delete all
   Secret ObjectSyncs by resource kind alone.

Before the rollout, run `hack/verify-cloudcore.sh` and, with Helm installed,
`hack/verify-cloudcore-chart.sh`. The standalone Go check covers CloudCore
packages, shared unit tests and the Viaduct packages loaded from staging;
it does not provision Kubernetes for the separate cluster integration suites.

For the feature-off canary, leave `domainCertificateSyncNamespace` empty
and reconnect a controlled batch of existing edges without resetting their
local databases. Compare connected-node counts and connection reports with
the previous build. Check that ordinary ConfigMap and Secret updates and
deletes converge after reconnect, and that replacement connections do not
leave stale sessions. Record the build and observations before extending the
rollout. A passing loopback TLS test does not validate a deployment's load
balancer, cluster, or reconnect load.

### Optional single-namespace CloudCore canary

If the canary's ordinary reliable workloads are already isolated in a single
namespace, set `modules.cloudHub.objectSyncNamespace` to that namespace
(`cloudCore.modules.cloudHub.objectSyncNamespace` in Helm).
CloudHub and SyncController share one informer whose List and Watch requests
target the namespaced API path. A client-side guard rejects all-namespace and
out-of-scope ObjectSync API requests. Reliable downstream traffic for other
namespaces is skipped; cluster-scoped ClusterObjectSync and the certificate
stream retain their own scope. DynamicController must be disabled. This is
not a tenant isolation boundary or a general fix for a namespace containing
both the large legacy inventory and the canary workloads. Leave the option
unset to preserve the default cluster-wide behavior.

Keep SyncController enabled when evaluating ordinary workload delivery with
the **single-namespace informer canary**. This does not apply to the on-demand
canary below, which is incompatible with SyncController. Serving certificates
and media with SyncController off does not verify offline Pod deletion.

For a separate CloudCore group in a shared test API server, optionally set
`modules.cloudHub.stateNamespace` to isolate its CloudHub credential Secrets
and its CloudCore startup ConfigMaps. This option does not change the
ObjectSync or certificate catalog namespace. Leave it unset for the default
state namespace, and use the same setting for replicas of one group.
With Helm, set `cloudCore.modules.cloudHub.stateNamespace`. Keep this existing
namespace exclusive to CloudCore because it contains the CA private key
and join token. It cannot also be a configured certificate source or
catalog namespace. Use `keadm gettoken --namespace <state-namespace>` with
this version of keadm. Older versions and commands without this flag only
read from `kubeedge`. When running the external iptables manager, pass the
same namespace with `--state-namespace`.

### Experimental on-demand checkpoint canary

Set the following fields in a dedicated CloudCore config file. The explicit
`modules.cloudHub.objectSyncNamespace` confines namespaced reliable delivery
and checkpoint point requests. The bundled Helm chart does not expose
on-demand mode or the SyncController switch as chart values. Use a dedicated
CloudCore YAML for this manual canary.

Before enabling on-demand mode, upgrade or disable every SyncController
that can see the same checkpoint resources. A binary without the hashed
checkpoint guard parses the dot-free `od-` keys as legacy keys with an empty
node name. It can delete those ObjectSync and ClusterObjectSync records
during garbage collection. Namespacing ObjectSync alone does not isolate
the cluster-scoped checkpoints.

```yaml
modules:
  cloudHub:
    objectSyncOnDemand: true
    objectSyncNamespace: canary-workloads
  syncController:
    enable: false
  dynamicController:
    enable: false
```

On-demand mode skips both checkpoint informer caches and rejects collection
requests for ObjectSync and ClusterObjectSync across the CloudCore process.
CloudHub must be enabled. Leaving `objectSyncOnDemand` unset keeps the
legacy checkpoint and SyncController behavior. The connection-owned message
pools described above apply in both modes.

The owning session performs lookups off the shared dispatcher. Each replica
shares a 50 operations/s budget, a burst of 10, at most eight concurrent API
calls, at most 1,024 active lookup entries and a 4,096-entry short-lived
cache. The point lookup and preparation run **before** the wire send, so
checkpoint API latency is part of delivery latency. The local admission timeout
and HTTP timeout are independent (two seconds each), subject to the enclosing
operation deadline. Cache entries and in-flight reads of unrelated keys are
not invalidated by another key's writes. A new checkpoint requires a definite
object-level NotFound. In the normal first-send path it takes a GET, CREATE and
UpdateStatus to prepare. The initial status uses the create response's UID
and metadata version. An ACK can advance only the prepared UID, using a
prepared metadata version for optimistic concurrency. On conflict it reads
the current record and checks UID and confirmed version before retrying.
Deletes initially use the UID and version observed before delivery. On
conflict, a fresh GET can retry with new preconditions only if the
checkpoint UID still matches. A missing or replaced checkpoint ends cleanup
without deleting a replacement.

On-demand checkpoints use an `od-` key with an unambiguous hash of the node
name and source UID. They do not reuse older experimental or legacy
checkpoints. Plan for one replay of live resources on migration. Do not
bulk-delete either set of records as part of enabling this mode.

Each session has a separate persistence worker with bounded 32-entry queues
for update ACKs and tracked delete ACKs. A full update queue cannot discard
delete cleanup. When the delete queue is full, tracked deletes are deferred
with jitter without delaying other wire sends. Cleanup backpressure stops
delaying a delete after the message is 30 seconds old. The UID-fenced delete
then goes to the edge even if no cleanup slot is free. If the queue is still
full at wire ACK, or if the session worker exhausts the delete retry budget,
the replica attempts to queue a deferred point delete. The replica queue
holds up to 128 waiting deletes plus one active delete, with up to two
DELETE attempts and one point GET per entry within four minutes of enqueue.
GET and DELETE share a five-requests-per-second cap within the overall
checkpoint API budget. Charging all three operations for every entry in a
full queue takes about 78 seconds at that rate, leaving headroom for API
latency and shared-budget contention. A sustained outage can still cause
work to expire. Deferred cleanup starts with the checkpoint UID and
resourceVersion observed before the wire send. On a conflict it can refresh
the resourceVersion once, only if the UID is unchanged and the checkpoint
does not confirm a source version after the delete. If the delete has no
numeric source version, the confirmed version must be unchanged. Otherwise
it preserves the checkpoint. A conflict, permanent error, saturation, or
expired work can still leave a checkpoint.
The session worker makes at most three attempts within ten seconds after
dequeuing an ACK. A missed update ACK does not prove the source was deleted
and never triggers cleanup. Its checkpoint may remain behind and cause a
later replay. These workers do not resend already acknowledged messages.
Preparation has an independent error budget,
a jittered 24–36 second retry window and jitter between retries. Local
admission pressure defers a message without consuming its HTTP error budget.
Missing metadata or permanent or exhausted preparation may still allow wire
delivery and ACK without a checkpoint. A delete without a source UID is
rejected. Orphan Pod deletes generated from edge status carry the reported
old Pod UID, not the UID of a same-named replacement.

Watch these CloudHub metrics for the canary:

- `KeRuntime_CloudHub_objectsync_on_demand` is `1` when enabled.
- `KeRuntime_CloudHub_objectsync_collection_blocked_total` counts rejected
  collection requests. Investigate any increase from startup.
- `KeRuntime_CloudHub_objectsync_point_requests_total` separates local
  `queue_timeout` (local concurrency or token budget) and `lookup_capacity`
  (1,024 reads already outstanding) from request `timeout`, server
  throttling and other outcomes. Check saturation and workload latency before
  changing rates or cache size. The reconnect canary below reached 500
  sessions but still saw local admission timeouts.
- `KeRuntime_CloudHub_objectsync_api_permission_degraded` is set per operation
  on 401/403 and clears after that operation succeeds. Check RBAC including
  the checkpoint `status` subresource when it remains set.
- `KeRuntime_CloudHub_objectsync_delivery_events_total` counts untracked
  sends, rejected UID-less deletes and abandoned ACK persistence. Correlate
  admission timeouts with the terminal delivery labels
  `untracked_prepare_expired`, `untracked_prepare_exhausted` and
  `untracked_prepare_queue_full`. Watch `delete_persist_backpressure`
  for saturation and
  `delete_persist_backpressure_expired` for acknowledged deletions that
  exceeded the session queue's wait. `deferred_delete_queued` counts
  successful handoff to the fallback queue, not another failure, so do not
  add it to the session counters. Check `deferred_delete_queue_full`,
  `deferred_delete_deadline`, `deferred_delete_failed`,
  `deferred_delete_conflict` and `deferred_delete_dropped` for unresolved
  cleanup. `deferred_delete_dropped` counts queued or interrupted work
  discarded on shutdown. Use the checkpoint key and UID in warnings to
  investigate individual records.
- `KeRuntime_CloudHub_objectsync_deferred_delete_backlog` counts waiting and
  active deferred cleanup on the replica, not orphan records stored in etcd.

On-demand mode has **no durable replay or offline reconciliation**. The
replacement session starts with an empty pool. Reliable messages still
waiting for a wire ACK on the old connection are not transferred, and
messages dispatched while no local session owns the node are dropped.
The connect-triggered ConfigMap and Secret snapshots may refresh current
objects but do not replay all missed changes or deletions. This mode does
not guarantee delivery of an offline Pod delete or persistence of every
wire ACK across disconnects. Deferred cleanup can survive replacement of
the originating session once it has been accepted by the replica queue, but
it cannot survive a CloudCore restart. Do not expand production traffic
before testing offline deletion, cross-replica recovery and concurrent
reconnect with representative workload churn.

#### Isolated reconnect validation

The isolated run on `c0509f626` kept 3,000,000 historical ObjectSync records
in place. At the two test tiers, all 201 and all 500 CloudHub sessions
reconnected after cold restart in 15.26 and 15.47 seconds respectively.
At each tier, one EdgeCore ran the workload runtime. The other 200 or 499
processes ran EdgeHub and MetaManager on the same generator host. These
are connection counts, not counts of workload-Ready Kubernetes nodes.

After reconnect, all 25 and 49 probe Pods at those tiers respectively
confirmed create and update ACKs, and all their checkpoints were removed
after deletion. The probes ran on two sessions per tier, only one with a
workload runtime. At the 500-session tier, the replica recorded 1,575 GET
attempts after restart: 602 successful, 49 NotFound, and 924 local admission
timeouts (58.7%). The denominator includes attempts stopped before HTTP
and retries, not distinct objects or messages. The delivery counter emitted
no `untracked_*` events in that interval, including no
`untracked_prepare_expired`, `untracked_prepare_exhausted` or
`untracked_prepare_queue_full`. The sampled deferred-delete backlog and
collection blocks remained at zero, with no deferred-delete events observed.

This verifies reconnect and a limited online workload batch, not the
representative workload-churn condition above. The live run did not
exercise deferred cleanup. Saturation and conflict handling in that queue
are covered by injected-failure regressions only and are not validated for
production rollout. These results do not establish offline or cross-replica
recovery, safe fleet-wide workload density, or production rollout readiness.

To roll back, keep a binary with the hashed checkpoint guard, set
`objectSyncOnDemand: false` and `syncController.enable: true` together, and
restart CloudCore. Do not start an older SyncController that lacks the guard
against a cluster where it can see `od-` records. Keep `objectSyncNamespace`
only if returning to the single-namespace informer mode. The informer and
SyncController resume collection reads and the associated cold-start cost.
Check for missed deletes using the legacy inventory and actual edge state.

The guarded SyncController skips hashed checkpoints in both its periodic
reconciliation and startup or node-deletion cleanup. Neither mode sweeps
`od-` records. Use the warning's checkpoint key to investigate individual
failed deletes. For inventory, use paginated, read-only requests from an
administrative Kubernetes client. A read-only client does not start a
SyncController or change checkpoints. Before deleting a record, verify source
identity and edge state and use UID/version preconditions. Never use checkpoint
age as proof that the source was deleted, and do not bulk-remove `od-`
records during a partial rollback.

## CI gates

The repository-input job checks the vendored dependency graph, formatting
and generated inputs with the same Go toolchain as the build. CloudCore
verification separately runs build, tests and `go vet`. These checks do not
run the previous whole-repository `golangci-lint` gate. The old lint target
can still be run independently in an environment with its dependencies.

### Legacy broadcast certificate journal with on-demand checkpoints

`modules.cloudHub.legacyBroadcastCertificateJournalNamespace` is an opt-in
alternative for the existing `miku-agent` AppSD broadcast delivery path.
It requires an explicit on-demand workload namespace and an existing,
dedicated ConfigMap journal namespace. Configure it in the dedicated CloudCore
YAML used for on-demand mode. It cannot cover a workload namespace that is
also a source for the authenticated certificate stream.

This mode leaves WebSocket admission and the EdgeController's existing
recipient selection and broadcast payload and ACK unchanged. It does not enable
the authenticated certificate stream or change that stream's authorization.
After the route and source UID are admitted to the journal, the original
legacy broadcast upsert is sent and acknowledged without a per-node
ObjectSync lookup, create or status update. A covered update waits if its
current route is not durable. It cannot fall back to creating an ObjectSync.
The existing deletion path still cleans up any previously tracked records.
Replies to explicit Secret queries are kept separate from asynchronous
broadcasts. A query receives its original correlated reply if still admitted,
or a correlated, keyless retry error if the response has been superseded or
the journal cannot admit it. Reissue the query to get the current version.
Neither response writes a per-node ObjectSync.

The journal stores route metadata, not keys or per-node delivery state.
For registered Ready edge Nodes it also supplies ACKed, **keyless** exact
AppSD cache-key removals, including on reconnection. This does not provide
offline reconciliation for Pod-mounted Secrets or the namespace/name-wide
MetaServer row. Use only for dedicated AppSD broadcast certificates with no
`nodeName` label. Ordinary and directed Secret deliveries stay unchanged.

The legacy journal does not impose a route quota by default. To explicitly
enable one, set `modules.cloudHub.legacyBroadcastCertificateJournalMaxRoutes`
to an integer of at least 32. Omit it or set it to 0 for no quota. An explicit
quota counts distinct historical routes, not live Secrets, and is split across
32 buckets. A bucket can fill before the total is reached. Deleting a Secret
does not reclaim its slot, and a key rotation on an already registered route
can still proceed. If existing history exceeds any bucket's configured share,
new registrations pause across all buckets.

To recover from a full bucket, raise or remove the explicit limit in the
CloudCore YAML for all participating replicas and roll out the configuration
with the same journal namespace and ConfigMaps. Do not delete shards to
reclaim space.
Once a replica has durably registered the route, queued upserts retry and can
deliver, and reconnecting nodes receive the current route on normal replay.
Verify that the blocked counter stops increasing and that pending routes are
ACKed. Whether or not a quota is configured, the historical routes accumulate,
so account for the resulting revocation replay when sizing reconnect batches.

Use one journal namespace for the participating replicas, distinct from
CloudHub state, workload, and authenticated certificate namespaces. Restrict
writes to trusted CloudCore operators. Keep history even during a rollback
while offline edges may still hold older routes. Verify the journal is healthy,
that real AppSD queries see new and rotated certificates, and that revoked
exact keys disappear after reconnect. In the same test, check that a new
domain and the first connection of a new Node create zero certificate
ObjectSync records. Cleanup of existing records remains a separate action.

Monitor `KeRuntime_CloudHub_legacy_certificate_journal_routes` for growth of
verified historical routes, including retired routes. The gauge is per
replica, so do not sum replicas sharing the same journal. During a refresh
failure it retains the last verified count. The
`KeRuntime_CloudHub_legacy_certificate_journal_healthy` gauge remains 1 if a
reconcile succeeds but blocks new routes on quota. In that case
`KeRuntime_CloudHub_legacy_certificate_journal_quota_blocked` is 1. A genuine
refresh failure reports health 0. Set a capacity alert suited to the expected
history and reconnect batches, even when there is no enforced quota.

The `legacy_certificate_journal_wait`, `legacy_certificate_journal_quota_blocked`,
`legacy_certificate_query_retry`, `legacy_certificate_ack_without_checkpoint`
and `legacy_certificate_revoked` results in
`KeRuntime_CloudHub_objectsync_delivery_events_total` track delivery behavior.
All participating CloudCores must use consistent configuration before scaling
the rollout. The standard Helm chart does not enable this on-demand profile.
Configure both the journal namespace and optional quota in its dedicated
CloudCore YAML.

### Pod readiness after reconnect

With namespaced on-demand checkpoints, CloudCore replays selected Running
Pods whose containers are ready while the Pod is marked unready. The edge
reports its own probe result. Check the same Pod UID in the API server.
The `KeRuntime_CloudHub_objectsync_delivery_events_total` result labels
`pod_readiness_replay_ack`, `pod_readiness_replay_ack_timeout` and
`pod_readiness_replay_checkpoint_unavailable` track replay delivery.
A replay waits up to 500 ms for the checkpoint and 500 ms for the ACK
per attempt, with at most two retries. `pod_replay_floor_dropped` counts
older updates suppressed after a replay. `pod_replay_floor_uncomparable`
counts opaque versions passed to the existing untracked delivery path.
