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
# NATS in NVCF

This page explains, in plain terms, how NVCF uses NATS and JetStream to move
requests from the invocation services to workers. For the NATS permissions a
worker gets, see [WorkerNatsPermissions.md](WorkerNatsPermissions.md).

## 1. NATS basics

NATS is a message bus. Services send messages to each other through it.

### 1.1 Subjects

A subject is an address. It is a string of words joined by dots:

```text
rq.us-east.<function-version-id>.<request-id>
```

There are two basic actions:

- Publish: send a message to a subject.
- Subscribe: ask NATS for every message sent to a subject.

Plain NATS does not store messages. If nobody is subscribed when a message is
published, the message is lost. Think of a radio channel.

### 1.2 Wildcards

A pattern can match many subjects:

- `*` matches exactly one word. `rq_polling.*` matches `rq_polling.abc`, but
  not `rq_polling.abc.def`.
- `>` matches one or more words at the end. `$JS.ACK.>` matches every subject
  that starts with `$JS.ACK.`.

## 2. Request and reply, and `_INBOX`

Every NATS message has three parts:

1. Subject: where the message goes.
2. Reply subject: optional. Where the receiver should send an answer.
3. Data: the payload.

A question and answer works like this:

1. Service A makes up a random, one-time subject such as `_INBOX.k3j9x` and
   subscribes to it. The NATS client library does this for you.
2. A publishes the question on the normal subject, for example
   `rq_polling.<request-id>`. It sets the reply subject field to
   `_INBOX.k3j9x`.
3. Service B is subscribed to the normal subject, so it receives the question.
   It reads the reply subject from the message.
4. B publishes the answer to `_INBOX.k3j9x`. Only A is listening there.

So the question travels on the normal subject. Only the answer uses `_INBOX`.
`_INBOX` is not a different kind of subject. It is a naming convention for
one-time reply addresses.

### 2.1 Who uses request and reply today

| Flow | Asker (A) | Answerer (B) | Question subject | Answer goes to |
|------|-----------|--------------|------------------|----------------|
| Poll on a long request | HTTP invocation service | Worker | `rq_polling.<request-id>` | Invocation service `_INBOX` |
| Client rejoins a session | gRPC proxy | Worker | `stateful_session.reconnect.<request-id>` | gRPC proxy `_INBOX` |
| Fetch next request from the request stream | Worker | NATS server (JetStream) | `$JS.API.CONSUMER.MSG.NEXT...` | Worker `_INBOX` |
| Other JetStream calls (info, purge, publish acknowledgement) | Worker | NATS server (JetStream) | `$JS.API...` or the published subject | Worker `_INBOX` |
| Worker login | NATS server | nats-auth-callout service | NATS internal auth subject | NATS server |

NVCF API (`nvcf-core`) is not A or B in any worker message flow. It only
answers an HTTP call during worker login. See
[How a worker gets its permissions](WorkerNatsPermissions.md#1-how-a-worker-gets-its-permissions).

Code references:

- Poll: `src/invocation-plane-services/http-invocation/crates/server/src/nats/mod.rs`
  sends, `src/compute-plane-services/worker-utils/worker/polling/polling.go`
  answers.
- Rejoin: `src/invocation-plane-services/grpc-proxy/proxy/invocation/function_invoker.go`
  sends, `src/libraries/go/worker/proxy/proxy.go` answers.
- Fetch: `src/libraries/go/worker/consumer/nats_consumer.go`.

## 3. JetStream: storage on top of subjects

Plain NATS forgets a message once it is delivered. JetStream is the part of
NATS that keeps messages until someone handles them. NVCF uses it to hold
requests until a worker is free.

### 3.1 Words used on this page

| Word | What it is | Example |
|------|------------|---------|
| Subject | An address. Every message is sent to a subject. Words are joined by dots. | `rq.us-west-2.<fv>.req1` |
| Stream | A named store inside the NATS server. It keeps messages whose subject matches its rule. The name has no dots. | `rq_us-west-2_<fv>` |
| Consumer | A named record inside the NATS server, attached to one stream. It tracks which messages were handed out and which are done. It is not a program. The name has no dots. | `rq_us-west-2_<fv>_workers` |

Other terms:

- `<fv>` is the function version ID.
- Request stream means the stream `rq_<region>_<fv>`. Each function version has
  one request stream per region.
- This page does not say "queue". NATS has an unrelated feature called queue
  groups.

### 3.2 Two kinds of subjects

1. Application subjects. NVCF picks the names. They carry NVCF messages.
   - `rq.us-west-2.<fv>.req1`: a request.
   - `nvcf.cancel.<fv>`: "stop this request".
2. JetStream API subjects. NATS picks the format. A program sends a message
   to one of these to ask the NATS server to do something with a stream or a
   consumer. The start is fixed. The stream name and consumer name fill in
   the rest.

| Fixed start (set by NATS) | Filled in (set by NVCF) | Asks the server to |
|---------------------------|-------------------------|--------------------|
| `$JS.API.CONSUMER.MSG.NEXT.` | `<stream>.<consumer>` | Give me the next message |
| `$JS.ACK.` | `<stream>.<consumer>.<numbers>` | Mark this message (done, still working, or not now) |
| `$JS.API.CONSUMER.INFO.` | `<stream>.<consumer>` | Describe this consumer |
| `$JS.API.STREAM.INFO.` | `<stream>` | Describe this stream |
| `$JS.API.STREAM.PURGE.` | `<stream>` | Delete messages from this stream |

Full example:

```text
$JS.API.CONSUMER.MSG.NEXT.rq_us-west-2_<fv>.rq_us-west-2_<fv>_workers
|------ fixed start -----||---- stream ----||------ consumer -------|
```

Notes:

- Only stream names and consumer names go into API subjects. Application
  subjects never do.
- Stream and consumer names cannot contain dots, so each one fills exactly one
  word of the subject.
- A NATS permission list is a list of subjects. A worker's list has both
  kinds. See [WorkerNatsPermissions.md](WorkerNatsPermissions.md).

### 3.3 One request, step by step

Example: function version `<fv>`, region `us-west-2`, request `req1`.

1. The invocation service sends the request.
   - It sends the request to the subject `rq.us-west-2.<fv>.req1`.
2. The request stream keeps it.
   - When the stream `rq_us-west-2_<fv>` was created, it got a rule: "keep
     every message whose subject starts with `rq.us-west-2.<fv>.`".
   - NVCF API or the HTTP invocation service creates the stream if it does not
     exist yet.
   - The NATS server checks each new message against every stream's rule. This
     message matches, so the server stores it in the stream.
   - The server tells the invocation service "stored". The request now waits
     in the stream.
3. A worker asks for work.
   - This is not the result. It is a short message that means "give me up to N
     requests".
   - The worker sends it to
     `$JS.API.CONSUMER.MSG.NEXT.rq_us-west-2_<fv>.rq_us-west-2_<fv>_workers`.
   - The reply address is the worker's `_INBOX.x`.
4. The NATS server hands out the request.
   - The server does this, not the worker. The server reads its consumer record
     `rq_us-west-2_<fv>_workers`, picks a waiting message that no worker has
     yet, and sends it to `_INBOX.x`.
   - This happens as soon as the ask from step 3 arrives and a message is
     waiting. If nothing is waiting, the server holds the ask and sends the
     next request when it arrives. The worker asks again after about 5
     minutes.
   - The message comes with a second address, its ack subject:
     `$JS.ACK.rq_us-west-2_<fv>.rq_us-west-2_<fv>_workers.<numbers>`. The
     numbers identify this one message.
5. The worker runs the request and sends back the result.
   - The request contains an address of the invocation service. The worker
     sends the result there over HTTP. The result does not go through NATS.
   - While it works, the worker sends "still working" to the ack subject
     every 10 seconds. Without this, the server assumes the worker died and
     gives the request to another worker. The wait is set on the consumer.
     Consumers created by current NVCF code wait 30 seconds. An existing
     consumer keeps the wait it was created with.
   - NATS delivers each request at least once, not exactly once. If the
     "still working" messages stop, for example because of a network problem,
     a second worker can get the same request while the first one still has
     it.
6. The worker says "done".
   - It sends "done" (an ack) to the ack subject from step 4.
   - The server marks the message done in the consumer record and deletes it
     from the stream.
   - If the worker cannot take the request, for example because it is full, it
     sends "not now" (a nak) instead. The server then gives the request to
     another worker.

Steps 3 and 4 use rows 10 and 12 of the worker permission list in
[WorkerNatsPermissions.md](WorkerNatsPermissions.md#2-the-permission-list-today).
Steps 5 and 6 use row 11.
