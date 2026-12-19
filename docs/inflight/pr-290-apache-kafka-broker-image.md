# astubbs#290 - the apache/kafka broker image: one part of it has landed separately

<!-- inflight-type: task -->
<!-- inflight-impact: coordination -->
<!-- inflight-state: deferred - needs a rebase onto a master whose broker container setup has since been rewritten -->

astubbs#290 (branch `test/apache-kafka-broker-image`) moves the integration-test broker from the
Confluent Platform image to the official `apache/kafka` image. It has been an open draft since
2026-08-12 and conflicts with master.

**Its readiness wait is already on master, so do not port it again and do not be surprised by the
conflict.** The Kafka 4.x CI lanes hit the defect that PR diagnosed - a created topic is not yet a
writable topic on a KRaft broker - and its fix was taken from the branch as it stood: the
`listOffsets` wait in `KafkaClientUtils#createTopicsBlocking`, and the write-up,
[`topic-created-is-not-topic-writable-kraft-2026-08-12.md`](../solutions/test-flakiness/topic-created-is-not-topic-writable-kraft-2026-08-12.md).
Both were copied without edits, so the rebase meets identical text in `KafkaClientUtils` and in the
write-up. <!-- post-merge: checked -->

**What is still only on that branch:**

- the image swap itself, `confluentinc/cp-kafka` to `apache/kafka`, and the deletion of the
  Confluent-Platform version mapping in `BrokerIntegrationTest`;
- broker auto-creation switched off, which is what turns the readiness wait from advice into an
  invariant - a test that produces to a topic it never created fails at the call site;
- `BrokerImageTest`, which asserts on the image the started container is actually running;
- the pin on `transaction.state.log.min.isr`.

**Why it is worth finishing, and what changed under it.** With `apache/kafka` the image tag is the
Kafka version, and that image is KRaft-only. astubbs#542 added a special case to <!-- post-merge: checked -->
`BrokerIntegrationTest#createKafkaContainer` that starts a `cp-kafka` image tagged 8 or later with
`withKraft()`, because Kafka 4 removed ZooKeeper. The image swap would make both that special case
and the version mapping unnecessary. The rebase therefore has to reconcile with that method, which
did not exist in this shape when the branch was cut.

**Not needed for a 0.6.x patch release** - it is test infrastructure only.
