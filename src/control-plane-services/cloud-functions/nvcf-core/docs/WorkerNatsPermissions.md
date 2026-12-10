<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->
# Worker NATS permissions

This page explains what `AuthCalloutService.createWorkerUserClaim()` does,
why a worker needs each NATS subject, and what changes when scoped worker
permissions are turned on.

Read [NatsInNvcf.md](NatsInNvcf.md) first. It explains subjects, streams,
consumers, and how one request moves through NATS.

## 1. How a worker gets its permissions

1. The worker calls NVCF API over gRPC (`WorkerConnectOnce`). NVCF API returns
   a worker token and the list of regions to read from
   (`GrpcWorkerService`).
2. The worker connects to NATS with that token.
3. NATS does not understand NVCF tokens. It asks the nats-auth-callout service
   (`src/control-plane-services/nats-auth-callout`).
4. The nats-auth-callout service sends the token to NVCF API over HTTP:
   `POST /v2/nvcf/webhook/nats-auth` (`WebhookController`).
5. `AuthCalloutService.validateWebhookPlugin()` checks the token and reads the
   function version ID from it.
6. `createWorkerUserClaim()` builds a permission list (a `UserClaim`) for that
   function version.
7. NATS enforces the list for the life of the connection.

Details of the list:

- `.pub(permission).sub(permission)`: the same subjects are allowed for publish
  and for subscribe.
- `.resp(max 1)`: the worker may send one answer to each question it receives.
- NVCF API sets no expiry (`ttl(null)` in `WebhookController`). A worker keeps
  the same permissions until it reconnects.

Only worker logins reach `createWorkerUserClaim()`. Other services, such as the
gRPC proxy and the HTTP invocation service, log in to NATS with their own
credentials and permissions.

## 2. The permission list today

`<fv>` is the worker's own function version ID.

| # | Subject pattern | What it's for | Own function only? |
|---|-----------------|---------------|--------------------|
| 1 | `rq.*.<fv>.>` | New requests for this function arrive here. | Yes |
| 2 | `stateful_session.lookup.*.<fv>.>` | For a long-lived session, the worker saves a session registration: a small record that says "I am handling request X." A client that disconnects uses it to find the same worker again. | Yes |
| 3 | `stateful_session.reconnect.>` | The worker waits here for a client that wants to rejoin its session. | No |
| 4 | `llsrq.*.<fv>.>` | Streaming requests for this function. They are sent live and not saved. | Yes |
| 5 | `nvcf.cancel.<fv>` | "The client left, stop this request." | Yes |
| 6 | `rq_polling.*` | A client checks on a long request. The check goes to the worker that owns it, and the worker answers "got it". | No |
| 7 | `$JS.API.STREAM.INFO.*` | Ask NATS to describe a stream. | No |
| 8 | `$JS.API.STREAM.PURGE.*` | Delete saved messages from a stream. The worker only needs this to delete its own session registration from row 2. | No |
| 9 | `$JS.API.CONSUMER.INFO.>` | Ask NATS to describe a consumer. The worker does this at startup to find its consumer. | No |
| 10 | `$JS.API.CONSUMER.MSG.NEXT.*.*` | "Give me the next request." See [NatsInNvcf.md](NatsInNvcf.md#33-one-request-step-by-step), step 3. | No |
| 11 | `$JS.ACK.>` | "Done", "still working", or "not now" for a request. See [NatsInNvcf.md](NatsInNvcf.md#33-one-request-step-by-step), steps 5 and 6. | No |
| 12 | `_INBOX.>` | Reply addresses. The worker gets answers from NATS here and sends answers to polls and rejoins. | No |

The list is long because the worker does several separate jobs: get work,
finish work, hold sessions, answer polls, and stop on cancel. Each action uses
its own subject, so each one must be on the list.

## 3. Scoped worker permissions

Setting: `nvcf.nats.auth-callout-scoped-worker-permissions`. Default: `false`.

When the setting is `true`, rows 7 to 11 change from wildcards to exact names.
NVCF API lists them for its own region and each secondary region. The request
stream names cover only the worker's own function version. The
`stateful_session_lookup_<region>` names cover one stream that all function
versions in the region share:

- `$JS.API.STREAM.INFO.rq_<region>_<fv>`
- `$JS.API.CONSUMER.INFO.rq_<region>_<fv>.rq_<region>_<fv>_workers`
- `$JS.API.CONSUMER.MSG.NEXT.rq_<region>_<fv>.rq_<region>_<fv>_workers`
- `$JS.ACK.rq_<region>_<fv>.rq_<region>_<fv>_workers.>`
- `$JS.ACK.*.*.rq_<region>_<fv>.rq_<region>_<fv>_workers.>` (newer ack format)
- `$JS.API.STREAM.INFO.stateful_session_lookup_<region>`
- `$JS.API.STREAM.PURGE.stateful_session_lookup_<region>`

Region names must be single subject words: no `.`, `*`, `>`, or spaces.

## 4. Impact of turning the setting on

Nothing is renamed. Subjects, streams, and consumers stay the same. No data
moves. The setting only changes the permission list that NVCF API hands out at
worker login.

In this section:

- Old list: the permission list in section 2.
- New list: the permission list in section 3.

### 4.1 When it takes effect

- Only new NATS connections get the new list.
- Connected workers keep the old list until they reconnect. This happens when
  a worker pod restarts, a NATS server restarts, or the network drops.
- Turning the setting off works the same way. Workers that already have the
  new list keep it until they reconnect. To roll back quickly, turn the
  setting off and restart the affected workers.

### 4.2 Rolling out one region at a time

Which list a worker gets depends on the NVCF API instance that answers its
login (section 1, step 4), not on where the worker runs. In the examples below,
"region A worker" means a worker whose login was answered in region A.

All scenarios below are safe because of one fact: a worker with the old list
and a worker with the new list use exactly the same subjects, streams, and
consumers. Only the permission check differs, and both lists allow every
subject that a well-behaved worker uses.

#### 4.2.1 Existing deployments, no worker restarts

- Every worker keeps the old list.
- Nothing changes for these workers until they reconnect.

#### 4.2.2 Existing deployments, some workers restarted, same region

- Restarted workers get the new list. Workers that did not restart keep the
  old list.
- Both kinds of workers read from the same consumer,
  `rq_<region>_<fv>_workers`, on the same stream, `rq_<region>_<fv>`. The
  server still hands each request to one worker at a time, as it does today.
  Delivery is at least once. See
  [NatsInNvcf.md](NatsInNvcf.md#33-one-request-step-by-step), step 5.
- To fetch work, both publish the same subject:
  `$JS.API.CONSUMER.MSG.NEXT.rq_<region>_<fv>.rq_<region>_<fv>_workers`. The
  old list allows it through the wildcard `$JS.API.CONSUMER.MSG.NEXT.*.*`. The
  new list allows it by exact name.

#### 4.2.3 Existing deployments, some workers restarted, across regions

Example: the setting is on in `us-west-2` and off in `us-east-1`. Function
version `<fv>` has workers in both regions.

- `us-east-1` workers have the old list. `us-west-2` workers have the new list.
- Can `us-east-1` workers take work from the `us-west-2` request stream? Yes. They
  publish `$JS.API.CONSUMER.MSG.NEXT.rq_us-west-2_<fv>.rq_us-west-2_<fv>_workers`.
  The old list allows it through the wildcard.
- Can `us-west-2` workers take work from the `us-east-1` request stream? Yes. They
  publish `$JS.API.CONSUMER.MSG.NEXT.rq_us-east-1_<fv>.rq_us-east-1_<fv>_workers`.
  The new list includes `us-east-1`, because `us-east-1` is one of the
  `us-west-2` instance's secondary regions.
- Acks work the same way in both directions.
- NATS checks permissions on the server the worker is connected to, at the
  moment the worker publishes. The message then crosses the super cluster
  gateway like any other message. The stream in the other region does not check
  the sender's list.

So work sharing between regions keeps working during a partial rollout. This
holds only if every region's primary plus secondary regions form the same set
(section 4.4, check 1).

#### 4.2.4 New deployments

- In a region with the setting on, new workers get the new list.
- In a region with the setting off, new workers get the old list.
- They share request streams with each other exactly as in sections 4.2.2 and 4.2.3.

### 4.3 Current workers

The worker code in `src/libraries/go/worker` and
`src/compute-plane-services/worker-utils` uses only subjects the new list
allows:

- Finding its consumer: `CONSUMER.INFO` on its own consumer.
- Fetching work: `CONSUMER.MSG.NEXT` on its own consumer.
- Acks on its own consumer.
- Saving and deleting its session registration: publish to row 2 and
  `STREAM.PURGE` on the lookup stream.

### 4.4 What can break

If a worker uses a subject that is not on its list, NATS rejects it with a
permissions violation. A worker that cannot fetch work stops serving requests
for its function.

Check these before turning the setting on in an environment:

1. Region sets match. Each NVCF API instance lists its own region as primary
   and the other regions as secondary. For example, an instance in `us-west-2`
   has primary `us-west-2` and secondaries `us-east-1` and `ap-south-1`. The
   new list covers the primary plus the secondaries. So the primary differs
   per region, but the full set of regions must be the same on every instance,
   with the same spelling. The worker reads from the regions it got in step 1
   of worker login. Its permissions cover the regions of the NVCF API instance
   that answered step 4. A worker can also pick up a changed region list later
   without reconnecting, and its permissions will not cover the new region
   until it reconnects.
2. Region names are valid. An invalid name, such as one with a `.`, makes every
   worker login fail, not just one function's.
3. Older worker versions. Workers built from older worker library versions may
   call other JetStream subjects. Check every worker image version still
   running in the environment.

Suggested order:

1. Confirm region lists and names in each environment.
2. Turn the setting on in one non-production environment.
3. Watch worker logs and NATS server logs for permissions violations.
4. Roll out to the remaining environments.
