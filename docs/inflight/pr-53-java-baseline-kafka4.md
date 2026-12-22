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
bump `kafka.version` 3.9.1 → 4.2.x plus the TestContainers CP image; migrate removed APIs
(`sendOffsetsToTransaction(Map,String)`, `MockConsumer(OffsetResetStrategy)`,
`new ConsumerGroupMetadata(String)`); downstream module audit; flip `test-kafka-compat` to a blocking
3.9.1 regression check; docs. Deferred further: `parallel-consumer-share` (KIP-932).
<!-- file-refs: N/A - the sentence says the plan is on the branch, not on master -->

**Users already run the 3.9-built jar on kafka-clients 4.x at runtime**, ahead of this work - astubbs#539
was a report from one, on 4.4.0. That broke only because main code reached into Kafka's non-public
`org.apache.kafka.common.utils` package, which 4.4.0 reorganised; the fix replaced both classes, and
`ArchitectureTest.noDependencyOnKafkaInternalUtils` now fails on any new dependency there (`Time` is
exempt). It is a guard on one package, not a compatibility claim. The same PR switched `test-kafka-compat`
back on, pinned to 4.4.0 and non-blocking, after migrating the test code to forms that compile against
3.9 and 4.x alike - so the suite now runs against 4.x on every PR, ahead of the 0.7.x move itself.

## The build JDK is a separate question from the baseline, and Error Prone waits on it

The baseline is the bytecode the published jar targets (Java 8 today, Java 11 under this work). The
build JDK is what runs `javac` - 17 today - and Jabel is what holds it there: Jabel 1.0.0's bundled
Byte Buddy refuses JDK 21 class files, so the build cannot move to 21 while Jabel stays. **Keeping
Jabel at `--release 11`, the option above marked try-first, moves the baseline and leaves the build
JDK at 17.**

That matters because Error Prone from 2.43.0 needs JDK 21 to load at all, and Jabel 1.0.0 cannot
run there, so no JDK currently satisfies both
([diagnosis](../solutions/build-errors/error-prone-jabel-and-the-jdk-that-satisfies-neither-2026-08-25.md)).
Error Prone is therefore pinned at 2.42.0 and `.github/dependabot.yml` ignores 2.43.0 onwards for
`error_prone_core` and `error_prone_annotations`. **When the build JDK reaches 21, remove those two
Dependabot ignores and take Error Prone and NullAway forward together** - the rules that change on
the way are in [`static-error-prone-rule-registry.md`](static-error-prone-rule-registry.md), and the
hold itself is a row in [`deps-deferred-majors.md`](deps-deferred-majors.md).
