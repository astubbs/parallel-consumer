# astubbs#53 - 0.7.x: Java baseline + Kafka 4

<!-- inflight-type: task -->
<!-- inflight-impact: coordination -->
<!-- inflight-state: deferred - 0.7.x by its own scope -->


**The only reason to move off Java 8 is Kafka 4.** kafka-clients 4.x needs **Java 11**, so that is the
target baseline ("don't be stricter than Kafka"). Jabel is what lets `javac` accept Java 17 syntax
while emitting Java 8 bytecode; the branch holds a provisional state (Jabel removed, `release=17`)
plus the Kafka 4 research docs.

Approaches, decided when the work actually starts:

- **Keep Jabel at `--release 11`** - zero source refactor. Currently breaks Lombok `@StandardException`
  generation with 25 errors; unproven whether a Lombok bump fixes it. *Try this first.*
- **Remove Jabel and rewrite** the Java 14+ syntax in ~9 core files, including the offset-encoding hot
  path.
- **Native Java 17** - dispreferred, drops Java 11-16 users.

Remaining units (plan on the branch, `docs/plans/2026-04-23-001-feat-apache-kafka-4-support-plan.md`):
bump `kafka.version` 3.9.1 → 4.2.x (the integration broker, `apache/kafka`, takes its tag from the
client version, so there is no image mapping to move with it); migrate removed APIs
(`sendOffsetsToTransaction(Map,String)`, `MockConsumer(OffsetResetStrategy)`,
`new ConsumerGroupMetadata(String)`); downstream module audit; flip `test-kafka-compat` to a blocking
3.9.1 regression check; docs. Deferred further: `parallel-consumer-share` (KIP-932).
<!-- file-refs: N/A - the sentence says the plan is on the branch, not on master -->

**Users already run the 3.9-built jar on kafka-clients 4.x at runtime**, ahead of this work - astubbs#539
was a report from one, on 4.4.0. That broke only because main code reached into Kafka's non-public
`org.apache.kafka.common.utils` package, which 4.4.0 reorganised; the fix replaced both classes, and
`ArchitectureTest.noDependencyOnKafkaInternalUtils` now fails on any new dependency there (`Time` is
exempt). It is a guard on one package, not a compatibility claim. The same PR switched `test-kafka-compat`
back on, pinned to 4.4.0 (non-blocking then, required checks since), after migrating the test code to
forms that compile against 3.9 and 4.x alike - so the suite now runs against 4.x on every PR, ahead of the 0.7.x move itself.
