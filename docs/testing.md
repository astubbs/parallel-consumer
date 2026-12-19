# Testing: suites, lanes, and the diagnostic tooling

How the suites are split, what the quarantine lane and chaos suite are for, and how to read an
ambient probe autopsy. The rule that governs all of it - **never weaken a test to make it pass
until you have established why it fails** - lives in AGENTS.md, because it applies whether or not
you have read this file.

## Rules that fire while you are writing a test

[`docs/testing-at-write-time.md`](testing-at-write-time.md) **owns that slice** - it is deliberately
short, and a `CLAUDE.md` bridge in every module's test tree imports it, so it arrives when a test file
is touched rather than waiting to be opened. This document owns everything else about testing.

Its load-bearing rule, stated here only as a pointer: **before committing a new or changed test,
sabotage the behaviour it guards and watch the test fail** - manual mutation testing, one test at a
time. A test that passes whether or not the behaviour is present is worse than no test, because it
stops anyone looking, and it never goes red to tell you. Three worked examples are in that file.

## Suites

- **Unit tests**: surefire, sources in `src/test/java/`. Run with `bin/ci-unit-test.sh` (no Docker
  needed).
- **Integration tests**: failsafe (`mvn verify`), sources in `src/test-integration/java/`. Uses
  TestContainers with the official `apache/kafka` Docker image (KRaft, no ZooKeeper), via
  `org.testcontainers.kafka.KafkaContainer`. Run with `bin/ci-integration-test.sh`.
- **Exclusion patterns**: `**/integrationTest*/**/*.java` and `**/*IT.java` are excluded from
  surefire and included in failsafe.
- **Kafka version matrix**: CI tests against multiple Kafka versions via `-Dkafka.version=X.Y.Z`.
  The broker follows automatically: `BrokerIntegrationTest` reads the client version off the
  classpath at runtime and pulls the image of the same name, so **there is no version mapping to
  keep in step** - the tag *is* the Kafka version. Images exist from 3.7.0 onwards; an older client
  falls back to a pinned image and says so loudly, because the pairing it claims to test no longer
  holds. `BrokerImageTest` asserts against the container that actually started, so an image change
  that failed to take effect cannot pass as one that worked.

- **A new test class is not running until you have watched it run.** `PCMetricsTest859` matched none of
  Surefire's include patterns (`Test*`, `*Test`, `*Tests`, `*TestCase` - this repo declares no
  `<includes>`, so the defaults apply), so its six regression tests were never collected, and sat
  dormant across four commits while CI stayed green. Put the issue number *before* the suffix:
  `PCMetrics859Test`. Prove it with `./mvnw -pl <module> -am test -Dtest=<Name> -DfailIfNoTests=true`
  (which turns "matched nothing" into a failure instead of a silent no-op), or check that
  `target/surefire-reports/<FQCN>.txt` exists - an absent report means the class never ran, and nothing
  warns you. `TestConventionRules` now fails the build for this, but it is wired per module by a thin
  `TestConventionsArchTest`, so **a new module has no guard until you add one**. Integration tests are
  selected by package instead, so an `*IT` name there is correct.

## A run that prints nothing is normal, and the flag that changes it

`parallel-consumer-core/src/test/resources/logback-test.xml` sets the root logger to
`${pc.log.level:-warn}`, so a passing run emits **nothing** from the library. That is deliberate - a
suite that floods stdout hides the one failure worth reading - but it looks identical to a run that
never executed, and the reflex is to start debugging the harness. Check
`target/surefire-reports/<FQCN>.txt` before concluding anything: an absent report means the class
really did not run.

Turn it up per command, never by editing the file:

```bash
./mvnw test -Dtest=TheOneTest -Dpc.log.level=info    # the library's own progress
./mvnw test -Dtest=TheOneTest -Dpc.log.level=debug   # per-record decisions
./mvnw test -Dtest=TheOneTest -Dpc.log.level=trace   # everything PC emits
```

A committed logger at `debug` or `trace` is a separate failure this repo already gates - see
`bin/check-test-log-config.sh`, which pins the four library modules to this harness and fails any
such logger, because the resulting flood is silent in exactly the way an empty run is.

## The ambient probe: contention artifact, or genuine bug?

Every broker integration test failure **emits** an `AMBIENT PROBE AUTOPSY` block (grep for
it) with rebalance-dwell and lag-stagnation violations plus per-partition frozen-committed detail.
It answers the contention-versus-bug question before you start manual diagnosis. Disable it with
`-Dambient.probe=off` or `@NoAmbientProbe` only when the probe itself is the problem (see
`AmbientProbeExtension`'s javadoc).

**Emitted reliably; found reliably only off the console.** The block is captured into the failsafe
XML that CI uploads, so it survives a truncated console log - and a fetched CI log here has been
cut mid-job twice, silently, with the autopsy past the cut. Fetch it from a route that cannot
truncate, and check the log you did fetch is complete before diagnosing from it:
[`docs/solutions/workflow-issues/gh-run-view-log-truncation.md`](solutions/workflow-issues/gh-run-view-log-truncation.md)
**owns those routes** and the completeness check.

**Locally there is no artifact, and the confirming re-run destroys the evidence.** CI uploads the
failsafe XML, so a failure's report survives being looked at; on a developer box the re-run writes
over `target/*-reports/TEST-<class>.xml` in place, taking the autopsy, the seed and the assertion's
actual-versus-expected with it. **Copy the report aside before you re-run** - `cp
parallel-consumer-core/target/*-reports/TEST-<class>.xml /tmp/`. The re-run that proves "it passes in
isolation" is precisely the one that overwrites the failure it is being compared against: on
2026-08-19 a `PCMetricsTest` sighting lost its actual-versus-expected that way, leaving only a
timing the ledger already had, and so could not be told apart from ordinary load.

**A failing chaos test's autopsy carries its own replay.** `chaos seed:` and `chaos replay:` sit
directly under the failure line, the replay command complete - the `chaos` tag is excluded by
default, so the seed alone does not select the test. **First move on a chaos failure is to run that
command, not to reason from the log**: the replay is the deciding experiment, and every sighting in
the confluentinc#857 ledger was settled by one. How the seed reaches the block, and why it lives
there rather than only in the run-start log line: `ChaosSeed` and `AmbientProbeExtension`'s
`captureChaosSeed`.

**`probe clean` is only informative when the probe's detectors could have fired.** Lag stagnation
needs `LAG_STAGNATION_MIN_LAG` (50) of real lag sustained past `LAG_STAGNATION_BOUND` (150s), and
rebalance dwell needs `REBALANCE_DWELL_BOUND` (15s). A test with a handful of records, or one that
fails inside a window shorter than those bounds, cannot trip either - so its autopsy prints
`probe clean` and the sentence beside it carries no evidence at all. Check the test's record count and failure window against those constants before
treating a clean probe as a finding. This is not hypothetical: the `commitTimeout` autopsy of
2026-08-07 read `probe clean` on a 15-record test that failed in 35s, where the thresholds are 50
records and 150s.

**The sharper case is a group that never formed at all**, where the probe cannot be informative
even in principle. A broker container that fails to start, Docker or network trouble, or anything
throwing before the clients open, leaves the detectors with nothing to sample - and produces a clean
autopsy indistinguishable from a genuine test fault. Seen on astubbs#116: `ContainerLaunchException:
Container startup failed for image confluentinc/cp-kafka:7.9.0`, autopsy `probe clean`, cause
Docker. **Read the autopsy's own `failure:` line first**; it is printed above the verdict precisely
so the exception is seen before the classification. The clean line now says only that nothing in
group progress explains the failure, and names this case, rather than pointing at the test.

## Quarantine lane (`@Quarantined`)

For tests that are red on master's *gating* CI when the fix lives in another, open PR. Do **not**
leave such a test red (ambiguous checks, error-prone merge decisions) and do **not** `@Disabled` it
(that loses the signal - a "known flake" can be a real product bug; see the drain-zombie write-up,
[`docs/solutions/test-flakiness/pc-silent-stall-under-contention-2026-07-29.md`](solutions/test-flakiness/pc-silent-stall-under-contention-2026-07-29.md)).

Instead annotate it `@Quarantined(reason, tracking, fixedBy)` (in core's shared test sources). The
test then leaves the gating suites - green means mergeable - but keeps running on every PR push and
after every merge to master (plus `workflow_dispatch`) in the "Quarantine Lane / tests" CI job,
whose summary carries pass/fail plus an audit of every quarantined test and its owner. The
seconds-fast "Quarantine Audit" job enforces the rules on every PR (registry drift and broken owner
claims fail fast; no tests run there).

**What "non-gating" means precisely.** That job *is* a required status check, but its test-running
step carries `continue-on-error: true`, so a quarantined test going red cannot block a merge. Its
registry and owner-claim steps have no such escape and do fail the job: the lane gates on the
registry staying honest, never on the test outcomes.

The live registry and task list is [`docs/quarantined-tests.md`](quarantined-tests.md), enforced by
`bin/check-quarantine-registry.sh` to match the annotations in both directions so it cannot drift;
`bin/check-quarantine-owners.sh` additionally verifies each entry's owner claim when it names one
(the owning PR exists, is open, and eventually removes the quarantine); an entry without an owner is
legal and flagged as an advisory, not an error.

Rules:

1. **No quarantine without evidence** - a diagnosed mechanism, or a recorded sighting ledger
   proving the failure is master-state. A hunch stays red and blocks, on purpose.
   [`docs/quarantined-tests.md`](quarantined-tests.md) **owns the full rule** and the reasoning
   behind the 2026-08-19 change from "diagnosis" to "evidence".
   **Where the sightings can come from without re-reading expired logs:**
   `bin/inflight.mjs codecov test <name>` prints that one test's recorded outcome per commit, and
   `codecov flaky` lists every test ever recorded with more than one outcome - history that outlives
   a CI log. It reports candidates and never a verdict, because the same evidence fits a regression
   that landed between two commits; rule 1 is unchanged by it.
   [`docs/inflight-tool.md`](inflight-tool.md) **owns those commands**.
2. **Quarantine is master-state, not PR-state** - see AGENTS.md, Testing.
3. **The owning fix PR deletes the annotation AND its registry entry in the same commit** after
   merging master, atomically restoring the test to the gating lane. An owning PR is the goal, not
   a precondition - unowned entries stay loud via the lane report and the release guard.

A non-empty lane blocks releases - see [`docs/releasing.md`](releasing.md). Run the lane locally
with `bin/quarantined-test.sh`.

## The transactional claim register (`@Tag("transactions")`)

`TransactionalClaim` records every transactional guarantee this project documents, and
`TransactionalClaimCoverageTest` gates the register in both directions: each claim recorded as
covered must be referenced by a `@ProvesClaim` test method, and each claim's recorded sentence must
still appear in the javadoc or README it was taken from. It is broker-free and untagged, so it runs
in every default build rather than only in the lane holding the proofs.

Nearly every `@ProvesClaim` method carries `@Tag("transactions")`, which is **not** in the pom's
default `excluded.groups` - so an ordinary build runs the proofs and the register together.

**Exclude that tag and the register fails rather than reporting coverage it did not exercise.**
Before this gate existed, `-Dexcluded.groups=transactions,...` deselected every tagged proof while
the register still reported every claim covered, every parked claim explained and every sentence
intact - a fully green report over a run that verified nothing, because the register reads compiled
annotations and cannot see what the run selected. `RunTagFilter` closes that: `pom.xml` forwards
`${included.groups}`/`${excluded.groups}` into the test JVM through `systemPropertyVariables` on
**both** surefire and failsafe, and the register refuses to certify a run whose tag filters
deselected the proofs. Tag filters are checked, lane selection is not - `bin/ci-unit-test.sh` skips
the ITs by design, and the register deliberately spans both lanes.

If you hit that failure, the fix is to stop excluding the tag, not to weaken the gate. Deleting the
`systemPropertyVariables` block does not quietly disable it either: `RunTagFilter` raises, because a
filter it cannot read must never read as "nothing was filtered".

## Does a test earn its place? Mutate a guard and see who notices (optional)

**Reach for this when a test's value is disputed** - two reviewers wanting opposite things, or a
slow/flaky test somebody wants to keep on the grounds that it "covers" something. It is not a routine
step; it costs a few builds, and most tests never need it.

The method, which settles the argument instead of continuing it:

1. Name the guards in the code under test - the specific conditionals or flags the test claims to
   protect.
2. **Break ONE at a time**, in main code, locally, never committed.
3. Run every candidate test against each mutant.
4. Tabulate which tests go red for which break. A test that kills no mutant another test does not
   already kill is **redundant for the guards you mutated** - which is not the same as covering nothing.
   A finite, hand-picked mutant set cannot show that: the test may uniquely assert an output, an ordering
   property, or a race that none of your mutations disturbs. So the table is evidence for a deletion
   argument, never the whole of one - read the test and say what else it could be asserting before you
   remove it.

**Worked example, and why it was worth the builds.** `ManagedPCInstanceLifecycleTest` existed to catch
the astubbs#292 double-submission race. Four reviewers flagged it and split between "delete it" and
"harden it", so nobody acted. Three mutants over the four guards in `ManagedPCInstance` settled it:
the test killed **none** - including the scenario its own javadoc named - while the older
`ManagedPCInstanceLifecycleIT` killed both real mutants deterministically, broker-free, in a hundredth
of the time. Deleted, with the table in the commit message.

Two things that make the result trustworthy:

- **Fix the test's own bugs before measuring**, or you measure a broken test. That one bypassed the
  guard it was verifying in its own setup, and had to be corrected first.
- **Watch for equivalent mutants.** A mutant that changes no observable behaviour is not evidence
  about anything - one of the three above was probably equivalent, and the write-up says so rather
  than counting it.

A `@RepeatedTest` is the shape to look at hardest: repetition is what you reach for when you cannot
force a race and hope to draw it, so it is often a hope-based test sitting in a gating lane.

## Chaos Pain Suite (seeded bug detector - gates every PR, hunts on demand)

A seeded, calibrated chaos suite (`integrationTests.chaostests`: `ChaosConductor`, `ProgressProbe`,
`ChaosScenarioBase`) that hunts the "alive but not progressing" bug class: rebalance-dwell zombies,
protocol-invisible per-partition lag stagnation (Class 2), drain overruns, and record loss or
duplication. Tagged `@Tag("chaos")` and excluded from all default and gating suites via `pom.xml`'s
`excluded.groups` default.

W1 and W4 make no ordering claim and record no history: they run `UNORDERED` over a unique key
per record, so `KeyOrderLedger` is W5's instrument alone. `KafkaTestUtils.checkExactOrdering` is
the no-redelivery equivalent for mock-consumer tests and must not be reached for from a
rebalance test.

**What it can assert, so you know whether a question is already answerable.** Reach for an existing
capability before building one - the calibration behind each of these is the expensive part, not the
code:

| Capability | Where | What it catches |
|---|---|---|
| Loss and bounded duplication | `ProgressProbe`'s ledger | a record never arrives, or arrives more often than a disturbance explains |
| **Per-key ORDERING and concurrency** | `KeyOrderLedger` | a key's offsets going backwards, or two deliveries of one key in flight at once |
| **A stalled instance** | `InstanceStallProbeIT`, `ProgressProbe` | a member present and heartbeating while making no progress |
| Lag stagnation (Class 2) - **reports, never gates** | `ProgressProbe` observations | a committed offset frozen while lag grows, group STABLE. **A timing measurement: crossing the bound does not fail the run** - see below |
| **A commit that never lands** | `UncommittedCompletionDetector`, `WedgedPartitionRedControlIT`, `UncommittedCompletionProbeIT` | a partition whose completed work is not reaching the broker, while the instance's other shards keep completing - the half of the per-shard gap closed on 2026-09-09 |
| **Watching a stall instead of killing it** | `-Dchaos.diagnoseStallRecovery=true` | keeps a stalled run alive so its state can be read |

**Class 2 lag stagnation reports, and only reports - read its findings as speed, never as a verdict.**
`CLASS2_STALL/LAG_STAGNATION` lands in `ProgressProbe`'s `observations`, not its `violations`: it is
printed in the run summary and the ambient autopsy, and it fails nothing. The detector watches a
partition's COMMITTED offset, which one incomplete record legitimately pins while the shard behind it
completes work normally - so a busy fleet and a wedged one are indistinguishable to it. Three replays
say so: seeds `4734674029169027864`, `6825864417772979246` and `4044221734199516240` all cross the
bound and then drain completely, the latter two being the seeds
[`bug-857-family.md`](inflight/bug-857-family.md) nominated as its strongest evidence.

**Two consequences worth carrying.** A `lagStagnation` peak in the 151-155s band is what a crossed
150s bound looks like *whatever crossed it* - the probe samples every 5s, so the number is bound plus
detection latency and encodes no severity; do not read a tight cluster of them across runs as
corroboration. And the liveness claim the bound was standing in for now belongs to
`INSTANCE_STALL/NO_WORK_COMPLETED`, which watches COMPLETIONS, so it does not fire on an instance
that is finishing records however slowly. Read that as **only a SUCCESSFUL result re-arms it** -
`onFailureResult` and the revoked-partition drop both return a work result and notify nothing, and
the bound's arithmetic budgets for the second but not the first. `ProgressProbe#INSTANCE_STALL_BOUND`
owns the detail, including why the budget is not established for W1's continuous churn. A run where
Class 2 observes and `INSTANCE_STALL` stays silent is measured slow, not wedged. `Class2ObservationIT`
guards the routing; it is untagged deliberately, so it gates every default integration build.

**How literally "speed" should be taken: the crossing flips on `-XX:ActiveProcessorCount` alone.** One
seed on one tree fired no observation at the box's own processor count and fired at eight, two runs
each, every run draining to `inFlight=0` with full key coverage. So a Class 2 finding tells you about
the machine before it tells you anything about the code, and a crossing that appears on a loaded
runner and not on a laptop is the expected behaviour rather than a non-reproduction.
[`bug-857-family.md`](inflight/bug-857-family.md)'s `## A fourth open item` section **owns those
runs**, including the ledger entry they withdrew.

**The demotion REDUCED per-shard coverage. Half of that is closed as of 2026-09-09; the other half
is still open.** `INSTANCE_STALL` is per-INSTANCE, so one wedged shard on an instance whose other
shards keep completing fires nothing that gates - and the correctness ledger does not close it
either, because it counts records processed rather than offsets durably committed.

- **Closed: a commit that never lands.** `UNCOMMITTED_COMPLETIONS/COMMIT_NOT_LANDING` gates on the
  DIFFERENCE between a member's own next-offset-to-commit for a partition and what the group has
  actually committed, held across consecutive samples with the committed offset not moving and the
  group STABLE. It is not the demoted bound renamed: the quantity is two positions rather than an
  elapsed time, and the Class 2 false positive is excluded structurally, because an incomplete
  record pins `offsetHighestSequentialSucceeded` at exactly the offset the broker holds and the
  difference is then zero. `UncommittedCompletionDetector` owns the rule.
- **Still open: a shard that will never be dispatched again.** The signal above reads a PARTITION,
  and any incomplete offset in it pins the local watermark too - so a wedged key-order shard inside
  a partition still gates nothing.

The red control is `WedgedPartitionRedControlIT` (a real engine, broker-free, one partition's
commits answered and dropped; every existing gating detector shown green on it and the new one shown
red), and `UncommittedCompletionProbeIT` pins the re-arm rules. Both are untagged deliberately, so
they gate every default integration build.
[`test-per-shard-liveness-has-no-gate.md`](inflight/test-per-shard-liveness-has-no-gate.md) stays
open for the half that remains. Do not read "Class 2 was demoted" as "that case is covered
elsewhere".

**Recorded but not yet analysed - reach for this before adding instrumentation.** The ledger is an
event register: it writes down facts and lets the end-of-run assessment decide what they mean. So
some questions need only a new *analysis*, not new *recording*. Every `KeyOrderLedger.Delivery`
already carries `incarnationId`, `partition`, `epoch`, `key`, `offset`, `startSeq` and `endSeq`
(`null` while still running), and the full history is retained - the per-window grouping is a choice
`check()` makes, not a limit on what was captured.

The worked example is cross-epoch comparison, which was exactly this shape until astubbs#178: the
overlap half of the ledger compared only within an epoch, and the cross-epoch overlap it could not see
turned out to be a real engine defect. Closing it was an analysis change - `Delivery#serialisationWindow`
leaves the epoch out, and `check()` keys the overlap half on that - with no new recording. **If a test
needs a comparison the ledger does not make, write the comparison - do not add instrumentation for
it.** The calibration question that had parked it ("how long may a revoked owner legitimately still be
finishing?") was answered by the engine rather than by a number: within one incarnation the bound is
zero, because the re-delivery now waits for the flight.

Scenario cells, each isolating one disturbance shape: `ChaosChurnStormIT` (W1, continuous churn),
`ChaosRevokeUnderWorkIT` (W4, revoke while work is in flight), `ChaosKeyOrderIT` (key-ordered
processing under churn), `ChaosRevokeUnderWorkKeyOrderIT` (key order under revoke), and
`ChaosRevokeUnderWorkDrainIT` / `ChaosRevokeUnderWorkCooperativeDrainIT` - a 2x2 control arm over
assignor and stop-mode, whose weights are shared through `drainOnlyChaosWeights()` so the two cannot
drift apart.

**Two limits worth knowing before you trust a verdict.** `KeyOrderLedger`'s overlap check is scoped
to one incarnation, partition and key - across epochs, since astubbs#178 - so a **cross-instance
overlap** (an old owner on another JVM, or a previous lifetime of this one, still running past a
revoke while this owner takes the same key) is not reported, and cannot be: PC's promise is per
consumer, and nothing client-side can see a worker in another process. That shape is a real defect
this repo has already fixed once (astubbs#80), and the within-instance half of it is now both
prevented (`ProcessingShard#inFlightDepartures`) and detected. The second limit used to
be that `CLASS2_STALL` **gated** on a timing bound - it no longer does, and the reason is the limit:
it measures how long a committed offset stayed pinned, which one incomplete record does
legitimately, so a crossing only ever proved the bound was met and never that the backlog failed to
drain. Replays crossed it and drained completely. It now records a non-gating **observation**, which
is why the chaos job summary prints the peak rather than a verdict - read it as a speed number. See
`docs/solutions/best-practices/a-timing-bound-used-as-a-correctness-gate-manufactures-its-own-evidence.md`.

- **Run locally** (requires Docker; ~5-6 min):
  `./mvnw -Pci -pl parallel-consumer-core -am verify -DskipUTs=true -Dincluded.groups=chaos -Dexcluded.groups=`
- **Replay a schedule**: every run logs its seed and the full replay command, and a failure repeats
  both inside its autopsy block (above, where truncation cannot reach them); add
  `-Dchaos.seed=<seed>`.
- **CI**: on every PR as four gating shard jobs in `maven.yml` (`Chaos Pain Suite 1/4` to `4/4`,
  two scenario classes each, packed longest-first - `docs/ci.md`, "Chaos runs as four shards", owns
  the split and its guard); on-demand seeded hunts via `chaos-pain.yml`, e.g.
  `gh workflow run chaos-pain.yml -R astubbs/parallel-consumer -f seed=42 -f reps=3`. Both call
  `bin/chaos-test.sh`; a shard selects its classes through `CHAOS_SCENARIOS`, and a shard whose
  requested scenario produced no report fails rather than reading green. Unlike the local recipe
  above, CI runs **exclude** `@Quarantined` chaos scenarios (the Quarantine Lane owns those), so an
  unsharded run can select zero tests - the job summary flags that loudly.
- **Probe a fix PR** (the suite's primary purpose): on the fix PR's branch (merge master in first
  if the branch predates the suite landing there), run the suite at a commit before the fix - expect
  RED, and the violation names the mechanism - and again at the fix, expecting GREEN. The local
  recipe above includes `@Quarantined` scenarios (`-Dexcluded.groups=` is empty), so known-RED
  detectors still fire locally. `ChaosChurnStormIT`'s class javadoc has the full recipe.
- **A RED run is investigation food, not flake noise.** The probes are calibrated against the real
  historical drain-zombie defect (RED on pre-fix compositions, GREEN on fixed; thresholds sit in
  measured gaps). **Never loosen a probe to go green** - tune the workload or conductor instead.
- **A workload artifact reads exactly like a defect, and the tuning is the finding.** W5's calibration
  produced a 154s `CLASS2_STALL/LAG_STAGNATION` that was neither a stall nor probe noise: its heavy
  tail is spaced on the record index, so with `HEAVY_EVERY` a multiple of `KEY_SPACE` every heavy
  record landed on one key, and KEY ordering serialised the whole tail onto one shard. Its scenario
  javadoc carries the arithmetic, and `heavyRecordsMustNotAllShareOneKey` is the check - the pattern to
  copy is turning the conclusion into an assertion rather than a comment.

## Soak lane (`@Tag("soak")`) - hours-long hunts for a named field report, in no suite at all

A soak is a scenario that runs for **tens of minutes to hours** against one hypothesis, usually a
field report nobody has reproduced. It shares the chaos suite's scaffolding (`ChaosScenarioBase`,
`ManagedPCInstance`, `ChaosSeed`, the ambient probe) but not its job: the chaos scenarios are
*calibrated detectors that gate every PR*, and a soak is an *experiment you run on purpose*. The tag
is separate for exactly that reason - `soak` sits in `pom.xml`'s `excluded.groups` default, so a
soak is in no default suite, no gating lane, and **not the chaos shards** (those select classes by
name through `CHAOS_SCENARIOS`, so a new chaos-tagged class would be invisible to them anyway, but a
30-minute class in the chaos tag would still be picked up by the local `-Dincluded.groups=chaos`
recipe above).

- **Run one** - always name the class, because a lane whose members run for half an hour each is not
  something to select by tag alone:
  `./mvnw -Pci -pl parallel-consumer-core -am verify -DskipUTs=true -Dincluded.groups=soak -Dexcluded.groups= -Dit.test=<Name> -Dfailsafe.failIfNoSpecifiedTests=false`
  The last flag is required rather than optional - `-am` builds the parent module first, the named
  class is not in it, and failsafe fails the reactor there before core is reached (the trap
  `bin/chaos-test.sh`'s header owns for the chaos lane). It buys that at the price of a run selecting
  nothing exiting 0, so **read the scenario's own banner and summary lines out of the log before
  recording a green** - see "A SHARD THAT RAN NOTHING MUST NOT READ AS A PASS" in
  `bin/ci-integration-test.sh` for the same hazard in the gating lane.
- **This lane is not `bin/soak-test.sh`.** That script is unrelated: it repeats a *short* test many
  times under deliberate CPU contention to measure a flake **rate**. The `soak` tag is one long run
  of one scenario. The word does two jobs in this repo; say which you mean.
- **CI**: none, deliberately. A soak's result is a *rate under conditions*, and a lane that runs one
  repetition per PR would report a number nobody can read.
- **The result goes in a ledger, not in a verdict.** "Zero findings in one 30-minute run" is a
  sighting-ledger entry: it says the shape did not reproduce once, never that it cannot. Record the
  runs, the duration, the load shape, the seed, the broker image and the machine, in the
  `docs/inflight/` note that owns the question - and record the same summary in the scenario's own
  `Calibration status` javadoc block, the same convention the chaos scenarios use.
- **Name the arms you did not run.** A soak's value is mostly in what the *next* run should vary, so
  its javadoc lists the alternative arms in priority order, each changing one term - including the
  control arm that removes the term under suspicion and nothing else.

Members today: `CommitResponseTimeoutSoakIT` - the reproduction attempt for astubbs#175
(`Timeout waiting for commit response`), built from the workload shape of the now-closed astubbs#177
report; its question, candidate mechanisms and discriminator are owned by
[`bug-177-commit-response-timeout-unreproduced.md`](inflight/bug-177-commit-response-timeout-unreproduced.md).

## Lincheck lane (`@Tag("lincheck")`) - scheduler-controlled concurrency testing, never gates

Lincheck declares a class's operations and explores thread interleavings against a sequential
specification. It is the only tool class here that finds torn reads **nobody has named yet** - the
racing-double seam tests can only re-prove seams somebody already found by hand.

**Static analysis reaches one of the four calibration targets, not none of them.** Stock SpotBugs at
`effort=Max` and ArchUnit see nothing in the family, and that single configuration is the whole
measurement the original "nothing static sees this class" framing rested on - one analyser,
generalised to all of them. astubbs#356 measured fb-contrib's `MUI_CONTAINSKEY_BEFORE_GET` naming
`ShardManager.removeWorkFromShardFor` - astubbs#345's `containsKey`/`get`/dereference seam -
statically, in seconds, with no harness and no annotation. astubbs#345 has since removed that seam,
so the rule reports zero there; the measurement stands, the live finding does not. The other three stay out of reach:
astubbs#346's seam is a stale-check rather than `containsKey`-before-`get`, and the two
value-divergence torn reads are not what a check-then-act detector looks for. The clause above
survives intact, because the seam fb-contrib names is one somebody had already found by hand, while
the defect Lincheck turned up was on nobody's list.

Harnesses live in core's `bz.stub.parallelconsumer.state` package next to the classes they model:
`ShardManagerLincheckTest`, `PartitionStateLincheckTest`, `WorkManagerLincheckTest`, plus two
controls. **That placement is forced, not stylistic, so do not move them to a `lincheck`
sub-package**: `ShardManagerLincheckTest` drives the package-private `ShardManager.addWorkContainer`
and `removeAnyShardEntriesReferencedFrom`, and `PartitionStateLincheckTest` calls the `protected`
`PartitionState.createOffsetAndMetadata`. A harness models a seam, and the seams worth modelling are
usually the ones the class does not expose. Moving them out would mean widening main-code visibility
to suit a test, which trades a real encapsulation boundary for a tidier package tree; splitting only
the two that *could* move is worse still, because then the lane has no single home to document. The
two toolchain controls stay with them for that reason alone - they model nothing in `state`. The `lincheck` tag sits in the pom's default `excluded.groups`, and each gating wrapper
repeats it in its own hardcoded list - `QuarantinedAnnotationContractTest` is what fails when the two
disagree, because a tag the pom excludes and a wrapper does not runs in the GATING suite.

- **Run it**: `bin/lincheck-test.sh` (whole lane, about two and a half minutes - almost all of it
  `WorkManagerLincheckTest`, which since its inversion can never stop early and pays its whole bound
  on every run), or `LINCHECK_TEST=ShardManagerLincheckTest bin/lincheck-test.sh` for one class. Do not hand-roll the
  `./mvnw` line - **five flags have to line up and each fails silently on its own**: the group filters
  (an include alone selects nothing, the same trap the performance lane documents), `-Plincheck` for
  the JDK module opens the model checker needs, `-Dparallel-tests=false` (Lincheck installs a
  JVM-wide agent, so two of its classes in one fork share it), `-Djacoco.skip=true` (coverage
  probes are shared state and bury the trace), and `-Dpc.log.level=info`.
- **Read the trace**: that last flag is what makes a found interleaving printable at all - the
  harness logs it at INFO, and `logback-test.xml` defaults to warn.
- **STRESS only, over the product classes, and that is a tool constraint rather than a preference.**
  Lincheck's model checker cannot run on any Lombok `@EqualsAndHashCode(callSuper = true)` value type
  - `ShardKey` is one - and the commit path is not deterministic enough for it to replay.
  `LincheckSuperHashCodeProbeTest` is the tripwire that fires when that is fixed upstream.
- **`LincheckToolchainProbeTest` is a RED CONTROL and must never be deleted.** Lincheck degrades
  silently: a classpath conflict once left it reporting SUCCESS having instrumented nothing. A
  deliberately broken probe with a known answer is the only thing that tells a real "no violations"
  from a tool that was not looking.
- **A harness asserts a bug EXISTS only until its fix lands, and the flip is not always the clean
  one the contract promised.** Three shapes are in the lane now, and each javadoc says which it is:
  designed-red (`PartitionStateLincheckTest`, waiting on astubbs#344); inverted to Lincheck's own
  linearizability check (`RetryQueueLincheckTest`, `WorkManagerLincheckTest`); and still expecting a
  violation but asserting it is no longer the FIXED one (`ShardManagerLincheckTest`, which reports a
  different defect through the same operations). **The reason for the third shape is the rule that
  governs all of them: a harness pointed at one seam explores the others, so it can stop finding its
  own bug without going quiet - and its next assertion is not derivable from its own diff.** Re-run
  the whole lane when you land any fix it names, and re-check every harness, not just yours.
  `docs/inflight/test-lincheck-lane-open-items.md` carries the measurements.
- **Measure a new harness's hit rate across several runs before believing it.** An under-budgeted
  stress arm is a flake, and a flake fails this build with no retry, by design. Three green runs
  cannot tell a 0% miss rate from a 10% one, and `WorkManagerLincheckTest` shipped its first bound on
  exactly that evidence. **Deliberately under-budget instead**: run the harness at a bound low enough
  to miss most of the time, and the observed miss fraction gives the per-iteration probability, which
  prices every bound at once. Then raise `iterations` - never `@RepeatedTest`, never a retry, never a
  weaker assertion, all three of which destroy the signal the harness exists to produce. The
  arithmetic and a worked example are in the correction to §3.1 of
  [`docs/plans/2026-08-25-001-test-lincheck-poc-plan.md`](plans/2026-08-25-001-test-lincheck-poc-plan.md).
- **Raising `iterations` costs nothing on the path that matters.** Lincheck stops at the first
  violation, so a harness that finds its bug never reaches the extra iterations; only the run that
  was going to fail gets longer. Budget these arms for the miss case you can tolerate, not for the
  hit case you will actually see.

Calibration result, the obstacles, and the cost tables:
[`docs/plans/2026-08-25-001-test-lincheck-poc-plan.md`](plans/2026-08-25-001-test-lincheck-poc-plan.md).

## Experiment runners - instruments, not a lane

Every section above describes a **lane**: a way of running tests that reports pass or fail. The
scripts here are not a lane. They **drive** the chaos and performance lanes repeatedly and report a
*measurement* - a rate, a trajectory, a classification of what caught a failure. None of them
asserts anything, and none of them gates.

**Reach for one when your question is empirical.** "Does this fail, and why" is a test. "How OFTEN
does it fail, and does that move when I change X" is one of these, and running a test once cannot
answer it.

| Ask this | Run | Its question is | Where |
|---|---|---|---|
| How often does `largeNumberOfInstances` fail, and how? | `bin/exp-measure-large-instances-failure-rate.sh [n]` | **open** - unmeasured since the 2026-01 upstream report on confluentinc#857 | anywhere |
| Does that failure rate move with SCALE? | `bin/exp-sweep-large-instances-scale.sh` | **open** - rate rising with scale points at the group coordinator, flat points at PC | anywhere |
| Does the `NO_PROGRESS` detector MISS real failures? | `bin/exp-audit-stall-detector-silence.sh [n]` | **open, reopened 2026-08-31** - a detector that stays quiet on a real failure is worse than an absent one, because the suite goes green on its silence | anywhere |
| Did the async stall drain or wedge? | **RETIRED 2026-09-01 - answered** | the backlog drained on all six firings collected; method and discriminator in [`solutions/test-flakiness/collect-more-firings-not-more-seeds-2026-09-01.md`](solutions/test-flakiness/collect-more-firings-not-more-seeds-2026-09-01.md) |
| How often do `cooperativeStickyRebalanceShouldNotStall` and `gentleChaosRebalance` fail? | `bin/exp-measure-capacity-profiles-failure-rate.sh [n]` | **open** - both moved off the required `Performance Tests` gate onto `@Tag("capacity")` 2026-09-07 and had run nowhere since; this is their sampler, on the same weekly cadence as `largeNumberOfInstances` | anywhere |
| Is a seed that replays clean on an idle box a WEDGE under CPU load? | `bin/exp-instance-stall-load-versus-idle.sh <seed>...` | **answered 2026-09-08 for the `INSTANCE_STALL` line of `ChaosChurnStormIT` - no.** Six runs, three seeds, two load levels: zero `INSTANCE_STALL` dumps and zero violations, every accused member busy in user code (`docs/inflight/bug-857-family.md`, "2026-09-08: the load arm"). **Open, and this is what keeps the runner: the `ZOMBIE_MEMBER` arm** - its only two recorded seeds, `7731567379755737438` and `1053013618367208111` in `docs/inflight/test-857-churn-storm-async-stalls.md`, were not in that grid and have only ever been replayed idle - **and the busy-observation threshold**, since `-Dchaos.instanceStallDumpAfterSeconds=20` arms the window rather than calibrating what a busy count means. The dose-response is *not* one of them: its stated half was refuted, and re-asking it needs a quiet machine, not a new instrument. **Retire when both are settled** - method to `docs/solutions/`, script deleted; `bin/lib/cpu-load.sh` stays regardless, `bin/soak-test.sh` shares it | anywhere, but a dose-response arm needs an otherwise idle box |
| All of the above, unattended, one tally | `bin/exp-batch-857.sh` | a batch of whatever was outstanding when it was written - read its header before trusting its scope | local only |

**"Local only" is enforced, not advisory.** Those two compare this tree against sibling worktrees
(`.claude/worktrees/pr29`, `.claude/worktrees/pre-344`) that exist only where somebody cut them, so
they refuse to start without them (exit 2) rather than recording a missing-tree row and finishing
green. They are deliberately absent from the dispatch workflow's choices for the same reason.

The tracking note for that first row lives on the branch the runners came from and is not on master
yet, so the row deliberately cites no path - a link into a file that only exists on another branch
reads as a broken reference to everyone else. Grep `docs/inflight/` for `largenumberofinstances` once
that work lands, and add the link then.
<!-- file-refs: N/A - deliberately names no path, for the reason stated -->

**Choosing between these and the lanes above:**

- Replaying a known schedule to see a failure again -> `bin/chaos-test.sh` with `CHAOS_SEED`.
- Running one scenario once while you change code -> the IT directly, or the chaos lane.
- Asking how often, at what rate, or whether a number moves -> an experiment runner.
- Hunting a field report nobody has reproduced, over tens of minutes -> the soak lane above.

The distinction that matters is that a rate needs N runs. A single run gives a pass or a fail, which
is not a rate, and no lane in this repo aggregates results across runs.

**The single-tree ones can be dispatched instead of run locally.** `.github/workflows/experiments.yml`
offers each of those as a `workflow_dispatch` choice on the high-CPU runner, which is where the
expensive ones belong - a ten-iteration batch is a runner-hour, not a desk-hour. The `largeNumberOfInstances`
rate and the other two capacity profiles' rate each also run weekly on their own schedule slot, because a
rate nothing samples stays unmeasured. **Nothing here runs on push and nothing gates**; that workflow's
header carries the reasoning, including why gating on a rate would need a threshold nobody has the
spread to choose.

**When a question in that table is ANSWERED, the row and the script both go**, and the method moves
to [`docs/solutions/`](solutions/). [`bin/AGENTS.md`](../bin/AGENTS.md) owns that lifecycle; this
table is the discovery half of it, and a row that outlives its script is worse than no row.

## Mutation-check every new assertion, not just the risky-looking ones

Delete the guard an assertion claims to pin, run the test, confirm it fails, restore. An assertion
that cannot fail is worse than none, because everyone after you counts it as coverage - and reading
does not find one: three assertions written on astubbs#296 all read as strong, and all passed
against a deleted guard, the last of them surviving two review rounds. The mechanism (a loop whose
first pass moved the state out of the branch it was counting), the repair, and the
counting-assertion heuristics:
[`docs/solutions/test-flakiness/vacuous-counting-assertion-loop-changed-its-own-precondition-2026-08-18.md`](solutions/test-flakiness/vacuous-counting-assertion-loop-changed-its-own-precondition-2026-08-18.md).

## Reusing test utilities

Shared client and broker helpers live in `KafkaClientUtils` (topic creation, producers, consumers,
PC builders) and `BrokerIntegrationTest` (the base class most integration tests extend). Before
writing a new helper or a raw `admin`/producer/consumer call in a test, search these two first and
extend them. Duplicating an existing helper is how bugs get reintroduced - a copy of topic-creation
logic once drifted to a 1-second timeout and became a flaky-CI source (see
[`docs/solutions/test-issues/`](solutions/test-issues/)). When you must add a helper, put it in the
shared util, not the test.

`KafkaClientUtils#createTopic` in particular carries a readiness contract you would have to
rediscover: it returns only once every partition can serve a leader-only request, because a topic the
broker has *accepted* is not yet a topic you can *produce to*, and producing into that window expires
an idempotent producer two minutes later under an unrelated error code. The write-up, with the control
arm and the weaker check that was not enough, is
[`docs/solutions/test-flakiness/topic-created-is-not-topic-writable-kraft-2026-08-12.md`](solutions/test-flakiness/topic-created-is-not-topic-writable-kraft-2026-08-12.md).

The unit-test side has fewer of these, and the one worth knowing is `ForeignThread` - one named,
daemon, single-threaded executor with `run` (rethrows) and `catching` (returns what was thrown). Every
thread-confinement guard can only be exercised by a second party, so every test of one needs it, and
two hand-rolled copies had already drifted apart before it was extracted: only one unwrapped the
`ExecutionException`, so an assertion failing over there surfaced here as a wrapper naming neither the
assertion nor the thread.
