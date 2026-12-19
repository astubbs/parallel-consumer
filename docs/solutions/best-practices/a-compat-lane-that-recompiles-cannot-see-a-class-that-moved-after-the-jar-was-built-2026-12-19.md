---
title: "A compatibility lane that recompiles cannot see a class that moved after the jar was built"
date: 2026-12-19
category: best-practices
module: build-system
problem_type: best_practice
component: testing_framework
severity: high
applies_when:
  - "Adding or reviewing a CI lane that claims compatibility with a dependency version other than the one the published jar is built against"
  - "A lane passes -Dkafka.version (or any dependency-version override) to a build that compiles"
  - "Main code imports a class from a dependency package that is not its public API"
  - "A user reports NoClassDefFoundError, NoSuchMethodError or another linkage error on a dependency version CI claims to cover"
symptoms:
  - "0.6.0.0 died on kafka-clients 4.4.0 with NoClassDefFoundError: org/apache/kafka/common/utils/CloseableIterator"
  - "A version-override compat lane is green while the published jar fails on that version in the field"
related_components:
  - development_workflow
  - infrastructure
tags:
  - binary-compatibility
  - compat-lane
  - kafka-version
  - linkage-error
  - published-artifact
  - control-arm
  - kafka-4
---

# A compatibility lane that recompiles cannot see a class that moved after the jar was built

## The rule

**For a library, test the artifact you publish against the dependency versions your users bring,
without rebuilding it.** A matrix that rebuilds per version tests a different artifact in every cell,
and none of them is the one on Maven Central.

## Context

The published jar is compiled once, against the pom's default Kafka (3.9.2). A Kafka 4 user puts
that jar next to their own `kafka-clients` and runs it. That configuration is "compiled against 3.9,
run on 4.4".

0.6.0.0 failed in exactly that configuration (astubbs/parallel-consumer#539). Kafka 4.4.0 moved two
classes main code used, `CloseableIterator` and `ByteBufferInputStream`, from
`org.apache.kafka.common.utils` to `common.utils.internals`. Neither is Kafka public API. The control
thread hit `NoClassDefFoundError` on its first pass, and died *silently*, because the control loop's
handler caught `Exception` only - so the processor sat in RUNNING consuming nothing.

The repo had a Kafka 4.x lane. It was `if: false`, because the 4.x build did not compile. When it
was switched back on it passed `-Dkafka.version=4.4.0` to a build that **recompiles**. That proves
"compiled against 4.4, run on 4.4", which is not what any user runs. Any Kafka change that still
compiles from source but breaks an already-compiled class passes such a lane and fails in the field:

- a class moved to another package (this incident),
- a method whose descriptor changed while the call site still compiles - a parameter widened from
  `int` to `long`, a return type changed to a subtype or a supertype the caller can still use, a
  method that became `static`,
- a constant inlined at compile time whose value changed.

Recompiling silently repairs every one of these, which is exactly why the recompiling lane cannot
report them.

## What the fix looks like

`bin/ci-built-against-default-run-on-kafka.sh` (two matrix entries in `.github/workflows/maven.yml`,
documented in `docs/ci.md` under `compat: built on 3.9, run on kafka 4.x`):

1. Build every module with **no** override: `clean install -DskipTests`.
2. Invoke the surefire or failsafe **goals** directly - `surefire:test`, or
   `failsafe:integration-test failsafe:verify` - with `-Dkafka.version=4.4.0`. A goal invoked
   directly runs no lifecycle, so nothing recompiles and only the test classpath moves.
3. Fail unless every test report records `kafka-clients-4.4.0.jar` on its classpath.

Step 2 must stay a goal invocation. Turning it into the `test` or `verify` phase recompiles, and the
lane becomes a slower copy of the recompiling ones that stays green. The script's header says so;
this document is why.

Step 3 exists because the failure mode of this lane is a green run that tested nothing new. If the
override never reached the forked test JVMs, every test would pass on 3.9.2 and the lane would look
exactly like a pass. Checking the classpath the reports *recorded* is an instrument that could have
said no (see
[`negative-results-need-an-instrument-that-could-have-said-yes.md`](../workflow-issues/negative-results-need-an-instrument-that-could-have-said-yes.md)).

## The control arm, and what made it convincing

The same method was run on `origin/master`, which still held the two moved imports. It failed at test
discovery with the real `NoClassDefFoundError: org/apache/kafka/common/utils/CloseableIterator`, no
test run: the 0.6.0.0 failure, reproduced by CI rather than by a user. On the fixed branch both suites
passed on kafka-clients 4.4.0 with no linkage error. Without the master run, a green lane would only
have shown the method did not *object* to the fix; the control shows it detects the break.

## The trap for whoever reads the logs

**A plain grep for `NoClassDefFoundError` is not a usable gate on this lane.** Two tests throw one on
purpose, to prove the control thread and the poll thread fail loudly on an `Error`:
`ControlLoopErrorIsFatalNotSilentTest` and `CommitResponseTimeoutSymptomTest`. The signals that mean
something are the lane's own result, and the absence of linkage errors *outside* those two classes -
`NoSuchMethodError`, `NoSuchFieldError`, `IncompatibleClassChangeError`, `AbstractMethodError`,
`ClassNotFoundException`.

## What else guards this, and what it does not cover

- `ArchitectureTest.noDependencyOnKafkaInternalUtils` fails on any main-code dependency on
  `org.apache.kafka.common.utils` other than `Time`. It guards the package that broke, at compile time
  against any Kafka version, but it cannot see a moved class elsewhere or a changed descriptor.
- A `jdeps -verbose:class` diff of the compiled classes against the target `kafka-clients` jar shows
  missing *classes* only. A removed or re-typed method is invisible to it.
- The non-recompiling lane covers the unit and integration suites only, and is `continue-on-error`
  until it has a green record. Chaos, performance and Lincheck still run against 3.9 alone.

## Prevention

- When a lane's purpose is "works with dependency version X", ask which artifact it runs. If the
  answer is "whatever this lane compiled", it answers a question no user is asking.
- Keep both kinds of lane. The recompiling lane proves the source still builds against X, which
  matters for the next release; the non-recompiling one proves the release already shipped works on X.
- Treat a non-public dependency package (`*.internals`, `*.utils`, anything not in the dependency's
  documented API) as a binary-compatibility liability, guarded by an ArchUnit rule like the one above.
- A version range in a lane (`[3.9.1,5)`) changes the lane's answer under an unchanged tree. Pin the
  version, and move the pin deliberately.

## Related

- [`topic-created-is-not-topic-writable-kraft-2026-08-12.md`](../test-flakiness/topic-created-is-not-topic-writable-kraft-2026-08-12.md) -
  the readiness defect that kept the 4.x lanes red once they ran, and the second lesson from the same
  work (astubbs/parallel-consumer#542). <!-- post-merge: checked -->
- [`prior-art-lives-on-branches-2026-09-01.md`](../workflow-issues/prior-art-lives-on-branches-2026-09-01.md) -
  how that readiness fix was found, after a refuted attempt.
