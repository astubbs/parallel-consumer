# `ChaosChurnStormIT` stalls - three sightings no known defect explains

<!-- inflight-type: bug -->
<!-- inflight-impact: misdirection -->
<!-- inflight-labels: concurrency -->
<!-- inflight-vetted: 2026-09-07 - still true and current (its last section is dated today): the diagnosis it records has landed in the tree - InstanceStallDetector now emits the non-gating INSTANCE_BUSY_IN_USER_CODE observation and reserves the violation for nobody-in-user-code, reads -Dchaos.instanceStallDumpAfterSeconds defaulting to the bound, and InstanceStallProbeIT.takesOneThreadDumpPerFiringInTheDefaultConfiguration pins the count. ChaosChurnStormIT still sets CommitMode.PERIODIC_CONSUMER_ASYNCHRONOUS and still never sets useCooperativeAssignor, so the opening argument holds; all three cited sibling notes still resolve. The torture-harness anchors are covered by the file-refs N/A comments already in the note Re-vetted 2026-09-08 after the load-versus-idle control arm (`bin/exp-instance-stall-load-versus-idle.sh`, recorded in `bug-857-family.md`, "2026-09-08: the load arm"): **PROPOSED closed for the INSTANCE_STALL line only** - not this note, and not the ZOMBIE_MEMBER arm, which those six runs never exercised. The starvation reading now has the LOAD direction as well as the idle one: three seeds, two arms, one term, and the firing CONDITION itself reproduced four times - a live member holding work with its count frozen past the 150s bound - with every early dump reading INSTANCE_BUSY and ten workers inside UserFunctions.carefullyRun. Zero INSTANCE_STALL dumps and zero INSTANCE_STALL violations in six runs. Recorded against it: the prediction's dose-response half was REFUTED (the one failing run was the lowest-load arm, and its loaded twin passed), so this proposes the wedge is ruled out, never that load drives the firing. Checked: InstanceStallDetector still reserves the violation for nobody-in-user-code and reports a working member as INSTANCE_BUSY_IN_USER_CODE, busyWorkersOf still returns BUSY_WORKERS_UNKNOWN=-1 into the accusing branch, and no run produced an unreadable dump. Owner-gated: this note is impact `misdirection`, so an agent proposes and an owner closes. -->

**Commit mode: `PERIODIC_CONSUMER_ASYNCHRONOUS`** (`ChaosChurnStormIT`, verified in source). This is
why the file exists separately, and it is the most important fact in it:

<!-- post-merge: checked -->
- The **astubbs#29 AB-BA cycle cannot close here.** In `PERIODIC_CONSUMER_ASYNCHRONOUS`,
  `ConsumerOffsetCommitter.commit()` falls through to `requestCommitInternal()` and never blocks, so
  there is no second edge.
- The **transactional revoke wait cannot run here** - it is gated on
  `options.isUsingTransactionCommitMode()`. See `bug-857-transactional-revoke-wait.md`.
- **astubbs#100 and astubbs#80 are landed.**

So unless one of the landed fixes regressed or is incomplete, **all three sightings below are
unexplained by every known member of the confluentinc#857 family.** That is either a fourth defect or
something outside the product. Nobody has said this out loud before, because the ledger these
entries came from never recorded commit modes.

**Confounds to discharge before calling it a product defect:**

- The chaos harness's own open teardown races - see `test-chaos-teardown-double-close.md`.
  `STOP_DRAIN` never sets `closePending` and `settleFleet` bypasses the one-closer guard, and
  churn-storm is `STOP_DRAIN`-heavy.
- Ambient load on the shared self-hosted highcpu runner - see
  `ci-disabled-jobs-and-runner-load.md`. Every detector that fired here is a *stall/stagnation*
  detector, and box saturation could starve consumers past a 30s bound.

**None of the three seeds below has ever been replayed.** The replays are the cheapest experiment
available and would discharge both confounds at once.

**Fourth sighting, 2026-08-12 - the `ZOMBIE_MEMBER` arm, and the probe genuinely fired.**
`ChaosChurnStormIT.churnStormMeetsSlosAndBalancesLedger` was killed fail-fast by `ProgressProbe` on
[job 94014375262](https://github.com/astubbs/parallel-consumer/actions/runs/31564815332/job/94014375262),
on astubbs#289 at head `976f88c65`. The failing wait is the `await()` in `ChaosChurnStormIT` aliased
`all messages consumed under churn`, whose `failFast` is `probe violation during run`:

```
ZOMBIE_MEMBER/REBALANCE_BLOCKED: group 'group-1-1929174831' dwelling in PreparingRebalance for 15s
(bound 15s) - a member is not answering the rebalance (protocol-unresponsive)
peaks: rebalanceDwell=15426ms lagStagnation=99137ms
```

23 frozen partitions, stagnant 96-101s, lag from 56 to 1132. **Replay seed `7731567379755737438`** -
the part no command can recover once the log and artifact expire:

    ./mvnw -Pci -pl parallel-consumer-core -am verify -DskipUTs=true \
      -Dincluded.groups=chaos -Dexcluded.groups= -Dchaos.seed=7731567379755737438

**The two sibling seeds from the same run are the control arm, not a footnote.** Both passed:
`ChaosRevokeUnderWorkIT` on `642714983109785585` and `ChaosRevokeUnderWorkCooperativeIT` on
`374908783265204320`. Same run, same runner, same broker image - so whatever this was, it is not an
ambient property of the machine that hour, and the two revoke-under-work scenarios did not draw it.

**The probe was not vacuous, and that needs saying so nobody dismisses it.** The rule elsewhere is
that a *clean* probe is only evidence when its detectors could have fired; the converse holds here.
`rebalanceDwell` reached 15426ms against a 15s bound, with 23 partitions stalled around 100s and
four-figure lag on several - a detector that fired on its own terms, not a short window that tripped
a threshold by accident.

**Which arm, and what it is not.** This is the `ZOMBIE_MEMBER`/`REBALANCE_BLOCKED` signature - a
member not answering the rebalance - and not the `CLASS2_STALL`/`LAG_STAGNATION` signature of the
second sighting. The zombie-member defect is recorded above as **landed** via astubbs#80, and the
<!-- post-merge: checked -->
family's original deadlock is astubbs#29's. **Do not read this entry as identifying
either.** It records a signature and a replayable seed; which defect it belongs to, if any, is what
the replay is for.

**Branch context: astubbs#289 is not a suspect, and here is why rather than an assertion.** It
changes documentation, logback *test* configuration, `<repositories>` blocks in three poms,
`CODEOWNERS`, deleted upstream CI files, one added unit test, and exactly one line of main source -
a `String` constant holding a documentation URL. Nothing on the rebalance, poll, commit or shutdown
path. As with the second and third sightings, the chaos suite randomises its seed per run, so other
branches passing the same day only means their seeds did not draw this interleaving.

**Retrieval note - the autopsy was NOT in the CI log.** GitHub truncated the job's log stream partway
through the run, so neither `gh run view --log` nor `--log-failed` contained the
`=== AMBIENT PROBE AUTOPSY ===` block, and the check-run annotations carried only
`Process completed with exit code 1`. The autopsy and all three seeds came from the **uploaded test
report artifact** (`highcpu-fast-feedback-reports-Chaos Pain Suite-*`), inside the failsafe XML for
the failing class, where the block is embedded in the captured system-out. Go there first for a
chaos failure; the console is not reliable for this and will look like the verdict simply does not
exist. This generalises beyond the entry - it belongs in the ambient-probe section of
`docs/testing.md`, which currently states that every broker integration test failure *log* includes
the block, and that file was owned by another branch when this was written.
**Fifth sighting, 2026-08-18 - the fleet-level `NO_PROGRESS` arm, twice in one night (this entry
and the sixth below share a signature).** `ChaosChurnStormIT.churnStormMeetsSlosAndBalancesLedger`
was killed fail-fast by `ProgressProbe` on
[job 95579861648](https://github.com/astubbs/parallel-consumer/actions/runs/32093367999/job/95579861648),
2026-08-18T02:52Z, on the astubbs#310 branch (docs+hooks only; since merged, branch deleted - the
run record survives):

```
NO_PROGRESS: fleet consumed count stuck at 98150/100000 for 30s (bound 30s)
```

Autopsy: 26 frozen partitions, committed stagnant 50-55s with live lag (56-1132); peaks
`rebalanceDwell=6644ms`, `lagStagnation=55152ms`. The fleet-level detector fired on its own terms -
98150 of 100000 consumed, then nothing for the full 30s bound - so the vacuity caveat does not
apply. **Replay seed `3086917415748208232`** - the part no command can recover once the log
expires:

    ./mvnw -Pci -pl parallel-consumer-core -am verify -DskipUTs=true \
      -Dincluded.groups=chaos -Dexcluded.groups= -Dchaos.seed=3086917415748208232

**Control arm from the same run:** both revoke-under-work variants PASSED with
`probe violations=[]` - cooperative on seed `4087023100803854645`, eager on `334227014609238766`.
Same runner, same broker, same hour.

**Correction worth recording: a truncated log misattributed this sighting before it was written.**
The `gh run view --job <id> --log` route returned 1654 lines and cut off inside the cooperative
revoke phase, whose (expected, non-fatal) `RebalanceInProgressException` churn then read as the
failure - a handoff circulated citing the cooperative test and seed `4087023100803854645`, which is
in fact the PASSING control arm. Do not replay that seed expecting a failure. The full 5948-line
log came from the run-logs archive
(`gh api repos/.../actions/runs/<run-id>/logs`, or `.../attempts/<n>/logs` for a re-run's earlier
attempt) - a second retrieval route alongside the fourth sighting's report-artifact note, and the
console-log truncation trap is the same one recorded there.

**Sixth sighting, 2026-08-18 - same test, same arm, four hours earlier, different branch.**
`ChaosChurnStormIT.churnStormMeetsSlosAndBalancesLedger`, killed by the same fleet detector on
[job 95584026682's run, attempt at head d96375053](https://github.com/astubbs/parallel-consumer/actions/runs/32078875110)
(2026-08-17T23:04Z), on astubbs#308 - a docs-only branch (ideation/strategy/ledger files, zero
product code), so the branch is not a suspect:

```
NO_PROGRESS: fleet consumed count stuck at 95382/100000 for 30s (bound 30s)
```

Autopsy: 28 frozen partitions; peaks `rebalanceDwell=3345ms`, `lagStagnation=82777ms`; run settled
at consumed=95667. **Replay seed `8603691233664838594`**:

    ./mvnw -Pci -pl parallel-consumer-core -am verify -DskipUTs=true \
      -Dincluded.groups=chaos -Dexcluded.groups= -Dchaos.seed=8603691233664838594

**Control arm, same run:** cooperative passed on seed `6926127865194591503`, eager on
`5980280513720170608`. The suite re-ran green on the same branch at head `bb5799df0` five hours
later - consistent with every prior sighting: seed-dependent, not branch-dependent.

**What two same-night `NO_PROGRESS` kills add up to.** This arm differs from the second sighting's
`CLASS2_STALL/LAG_STAGNATION` (per-partition stagnation, eager revoke) and the fourth's
`ZOMBIE_MEMBER/REBALANCE_BLOCKED` (member unresponsive to rebalance): here the *fleet-wide*
consumed count freezes outright with the group ostensibly live, under churn-storm weights
(`STOP_DRAIN`-heavy, high `joinAfterDrainBias`) rather than revoke-under-work. Both kills landed on
`ChaosChurnStormIT` - as did the fourth - so the churn-storm scenario is now the family's most
productive trap. Two replayable seeds with the same signature within four hours is the strongest
single-arm evidence the ledger holds; whichever defect they belong to, the replays are now the
cheapest next experiment the family has.

## A REPLAYABLE seed, 2026-08-28 - the first this line has ever had

Seed `9086872209853284830`, `ChaosChurnStormIT`, found by random-seed hunting in CI rather than by
replaying anything. Replayed locally on two trees, twice each:

- **fix branch: failed both times**; **master: passed, then failed.** Three of four runs reproduced.
- Every failure is the same shape - `NO_PROGRESS`, the fleet reaching roughly 95% of its target and
  stopping.
- A second seed found in the same sweep, `6078190770998307147`, did **not** reproduce in any of four
  runs. Recorded because it is the control that makes the first one mean something: seeds from this
  line are mostly one-offs, and this is the one that is not.

**It fires on master, so it is not branch-caused.** An n=1 reading of the first two runs suggested
otherwise and was wrong - the master arm failed on its second attempt. That inference had already
been ruled out for this line before: these sightings have appeared on branches carrying no Java at
all, and astubbs#373 was tested against this arm on a mode-matching hypothesis and fired anyway on
its own head.

**Why this matters more than another sighting.** Every entry above names replay as its deciding
experiment and none had ever been run - *"Not one of the five captured seeds has ever been
replayed"*. This line now has a handle: a seed that reproduces on demand, on a laptop, in minutes,
on unmodified master. That is what the deadlock needed and did not have until a purpose-built probe
was written, and it is the difference between a ledger of sightings and a defect somebody can chase.

**RUN, 2026-08-28: astubbs#344 is NOT the explanation.** Seed `9086872209853284830` replayed either
side of the encoder fix - `1cebce8fd` (pre) and current master (post) - failed on **both arms, every
run**. The prediction recorded before the run said this was the likely outcome, because the post arm
IS master and master already reproduced; the mode match was suggestive and wrong. Recorded as a
refuted hypothesis rather than deleted, so nobody re-derives it from the same mode coincidence.

Completed at three reps per arm: the pre arm failed most runs, the post arm failed all of them. So
master is no better than the tree before the fix, and at this sample size the direction between them
is not a finding.

**A third of the failures went red with `NO_PROGRESS` not firing at all** - one on each arm. That is
the more interesting result of this experiment, and it is a separate question: either this seed
produces a second signature, or the detector is missing occurrences it should catch. **It matters
because the demotion of the Class 2 bound left `INSTANCE_STALL` and this detector carrying the
gating liveness claim.** A detector whose silence cannot be trusted is worse than one that is absent,
because the suite reports green on its say-so. Establish which before reading any future silence from
it as evidence.

**The superseded reasoning, kept because the mode coincidence will occur to the next reader too.** astubbs#344 fixed an offset-encoder
double-read that is live in `PERIODIC_CONSUMER_ASYNCHRONOUS` and only there - the same mode as every
entry in this file - whose consequence is offsets marked complete while still incomplete. Replay this
seed either side of astubbs#344. If that is the mechanism, the pre arm reproduces and the post arm
does not. **The post arm is current master, which already reproduces** - so on the face of it
astubbs#344 is NOT the explanation, and the test is whether the pre arm reproduces harder. Say so
here either way.

Replay: `-Dchaos.seed=9086872209853284830 -Dit.test=ChaosChurnStormIT` with the chaos group included.

## Why this line was never settled: the discriminator does not exist for this scenario

Attempted 2026-08-28 and it silently did nothing. `-Dchaos.diagnoseStallRecovery=true` - the flag
that collapsed the entire `CLASS2_STALL` line by keeping the run watching instead of aborting, and
showing the backlog drained - is implemented in `AbstractRevokeUnderWorkScenario`. **`ChaosChurnStormIT`
extends `ChaosScenarioBase` and does not inherit it.** The flag is accepted and ignored.

So the question that settled Class 2 has never been askable here. Every entry in this file records a
detector firing; **not one records whether the fleet later recovered**, because nothing in this
scenario can watch past the abort. That is not an oversight in the sightings - it is a missing
capability, and it is why the line has stayed "either a fourth defect or something outside the
product" for its whole life.

**This is the highest-value next piece of work on this line, and it is small.** Lift the diagnostic
quiet phase to `ChaosScenarioBase` (or give the churn scenario its own), then replay
`9086872209853284830` with it engaged. The seed reproduces most runs, so an answer is minutes away
once the capability exists:

- **Backlog drains** - this is a timing proxy like Class 2 was, and this file collapses the same way.
  Most of its entries then stop being evidence of anything.
- **Consumption stays flat** - a real wedge, on unmodified master, reproducible on demand. That is
  the fourth mechanism, finally caught.

Until then, **no entry in this file distinguishes "wedged" from "slow"**, and none should be read as
if it did. That is the same error the Class 2 entries made for a year.

## ANSWERED, 2026-08-28: it DRAINS. This line is a timing proxy, not a wedge.

> STATUS: **BEYOND ARGUMENT 2026-09-09, on this section's own terms.** It asked for "a second firing,
> ideally on a different seed". There are now nine firings on four seeds, all drained, none flat - the
> six below plus `5650361238717170909` (this file's 2026-09-08 sighting), `3717713223451201639` on the
> hosted runner, and `87978223167568` replayed locally. The scenario's no-progress window was widened
> to 60s on that verdict.
> [`test-no-progress-window-may-not-transfer-to-w1.md`](test-no-progress-window-may-not-transfer-to-w1.md)
> **owns the verdict, the replay grid and which term moved**; what is added here is only that this
> section's stated bar was met.

The discriminator ran, on the first firing. Consumed after the violation: flat at 94878 for three
samples, then 99665, 100138, and on past the 100000 target - while inFlight fell from 114 to 67.
**It stalled, held, recovered and completed.**

So `NO_PROGRESS` on this scenario behaves exactly as `CLASS2_STALL` did: it measures how long the
fleet takes, and a busy fleet crossing the bound is indistinguishable from a wedged one. The seed
that reproduces most runs reproduces a SLOW run, not a stuck one.

**What that costs this file.** Every entry here is a detector firing with no recovery observation,
because until 2026-08-28 the scenario could not make one. On the evidence now available they are
timing measurements, and the "either a fourth defect or something outside the product" framing does
not survive as stated - the third option, which turned out to be the answer for Class 2, is that the
detector is measuring the workload.

**Held to one firing, deliberately.** The Class 2 demotion rested on two nominated seeds, both
draining. This is one seed and one firing. It is strong because it is the seed the whole line's
tractability rested on, and because the flat-then-climb shape is unambiguous - but a second firing,
ideally on a different seed, is what would put it beyond argument. **Do not delete the entries above
on the strength of this paragraph**; mark them and let a second run settle it.

**What is NOT closed by this.** The detector stayed silent on a third of the failures in the
astubbs#344 arms - that is a separate question and it is untouched here. A detector that both
over-fires on slow runs AND misses real ones is worse than either alone, and the liveness claim rests
on it.

## The detector-silence worry does NOT reproduce, 2026-08-28

Replayed the seed eight times and classified every FAILING run by what caught it
(`bin/exp-audit-stall-detector-silence.sh`). Five runs failed. **All five had `NO_PROGRESS` fire.** Not
one failure occurred with the liveness detectors silent.

So the "a third of failures went red with the detector quiet" observation, from the astubbs#344 arms,
**is not supported here and should be treated as suspect until re-measured.** The likelier
explanation is a measurement artefact on the observing side rather than a detector fault: those
counts came from grepping a run log, and grepping the wrong file has produced a wrong answer twice
already this week - the failsafe `.txt` that carries no log output, and a resources copy that was
never refreshed.

**What that changes.** The detector over-fires on merely-slow runs, which is established and is why
this line is a timing proxy. It does not, on this evidence, also under-fire. That is a materially
better position than "over-fires and under-fires", which would have made its silence worthless -
and it means the gating liveness claim resting on it is not as compromised as it looked.

**What would still settle it properly.** The original observation was on the pre-astubbs#344 tree,
not this one. If it matters, re-run the audit there rather than assuming the trees behave alike. Do
not close the question on this paragraph alone: it is one seed on one tree, and the claim being
tested was made about another.

## The detector "silence" is EXPLAINED, 2026-08-28 - it was a different detector, and my grep

Re-ran the audit on the pre-astubbs#344 tree, where the silence was originally observed. Five failing
runs. **Not one had all detectors silent.** Four fired `NO_PROGRESS`; the fifth fired a DIFFERENT
detector - dozens of hits across the zombie-member / instance-stall / key-order family - with
`NO_PROGRESS` at zero.

**That fifth run is the whole explanation.** The original observation counted `NO_PROGRESS` hits and
nothing else, so a failure caught by a different detector read as a failure caught by none. The
detector was not silent; **I was only listening on one channel.**

So the claim "a third of failures went red with the detector quiet" is withdrawn. There is no
under-firing problem. The detector over-fires on merely-slow runs - established, and why this line is
a timing proxy - and that is the whole of its fault.

**The lesson is the same one, in a fourth costume.** A measurement is only as good as what it looked
at: the failsafe `.txt` with no log output, the resources copy never refreshed, the test reshaped
between claim and measurement, and now a grep narrower than the question. Every one produced a
confident wrong answer, and every one cost one command to check.

**Kept as a finding: this seed produces more than one signature.** Four runs of one shape, one of
another, same seed and tree. Anything that classifies these failures by a single detector will
mis-file the minority case - which is exactly what happened here.

## CONFIRMED, 2026-08-28: it drains every time. The demotion is safe to act on.

Five further firings of seed `9086872209853284830`, each replayed with the recovery diagnostic. **All
five drained**, with consumption climbing from roughly 95,000 to past the 100,000 target every time.
With the original firing that is six for six, zero flat.

The demotion rested on one observation and now rests on six. **`NO_PROGRESS` on this scenario is a
timing proxy**, exactly as `CLASS2_STALL` turned out to be: it measures how long the fleet takes, and
a busy fleet crossing the bound is indistinguishable from a wedged one.

**The right instrument was more firings, not more seeds.** An earlier attempt hunted eight random
seeds for a second reproducer and found none. That was the wrong question - the known seed fires most
runs, so every replay is a data point, and five arrived in the time eight fruitless hunts had taken.
Worth remembering the next time a result needs strengthening: ask what a data point IS before
scaling up the search.

## Two instrument defects found while doing it, both mine

**The classifier called every drained run FLAT.** `paste -sd'->'` treats `-d` as a character LIST, so
it joined the readings with `-`; the `sed` then looked for `->`, matched nothing, and the integer
comparison failed silently into the else branch. Four runs whose trajectories plainly climbed were
labelled `FLAT-OR-UNCLEAR`. The data was right and every verdict was wrong - which is the more
dangerous direction, because a wrong verdict on a right number reads as a finding. Fixed to read the
two numbers separately.

**The second tree could never have answered anything.** The pre-astubbs#344 worktree predates the
lift of the recovery diagnostic into `ChaosScenarioBase`, so the flag is accepted and does nothing
there. Those runs DID fail - `errors="1"` in the failsafe report - but emitted no telemetry, and the
grep read that silence as "did not fire". **Comparing the trees needs the lift backported first**;
until then that arm is void, not negative.

## Unattended soak, 2026-08-29 - a rate at last, and three signatures in one night

An overnight rotation of five chaos scenarios on an idle M2 desktop (`bin/torture-overnight.sh`).
**`ChaosChurnStormIT` failed roughly one cycle in eleven. The other four scenarios failed not once,
across four times as many cycles.** Whatever this is, it is specific to W1 and it is not ambient
load - which is the control arm this file has never had, and it arrived for free. The run's
`SUMMARY.md` carries the per-scenario tallies; `grep 'END ' tally.tsv` reproduces them.
<!-- file-refs: N/A - the harness moved to branch test/overnight-torture-harness-v2; named here as the instrument that produced these runs, not as a file in this tree -->

The four are not one signature. They are three:

| Cycle | Signature | Seed |
|---|---|---|
| 51 | `NO_PROGRESS` fleet stuck at 97386/100000, 30s against a 30s bound | `87978223167568` |
| 166 | `NO_PROGRESS` fleet stuck at 97297/100000, 30s against a 30s bound | `106062481479157` |
| 111 | `INSTANCE_STALL/NO_WORK_COMPLETED` - instance 0 holding work (`queued=0, outForProcessing=18`), no work result for 151s against a 150s bound | `6077035105695` |
| 16 | no gating detector fired at all - `ConditionTimeoutException` on the outer 5-minute wait, with many non-gating `CLASS2_STALL` observations and a long list of frozen partitions | `43637745393105` |

The two `NO_PROGRESS` seeds belong to
[`test-no-progress-window-may-not-transfer-to-w1.md`](test-no-progress-window-may-not-transfer-to-w1.md),
which owns that calibration question and now carries them.

**Cycle 111 is the one to look at first.** `INSTANCE_STALL` is the *gating* liveness claim the
2026-08-25 Class 2 demotion leaned on - the detector argued to carry the real property the lag bound
only approximated. It watches completions and is re-armed by any returned work result, so it cannot
fire on slow-but-progressing. Here it fired with 18 records out for processing and nothing returning
for 151s. **If that one turns out not to drain, it is a better lead than anything else in this file.**

**Cycle 16 is a genuine detector-quiet failure, and I checked it the way this file says to.** The
"silence" recorded earlier in this file was explained as listening on one channel - counting
`NO_PROGRESS` hits only, so a failure caught by a different detector read as caught by none. So this
time the sweep was for *any* detector-shaped token, not one name
(`grep -ohE '[A-Z][A-Z0-9_]{4,}/[A-Z_]+|INSTANCE_STALL' probes.log | sort | uniq -c`). Two tokens
came back and they came back in equal numbers: `CLASS2_STALL/LAG_STAGNATION`, non-gating since
2026-08-25, and `INSTANCE_STALL` - and the equality is the finding, because every `INSTANCE_STALL`
mention sits **inside the `CLASS2_STALL` observation text itself**, where the explanation names it.
No `VIOLATION` line exists in that cycle at all. The likely mechanism is coherent rather than mysterious: a run
creeping forward slowly never holds the consumed count still for 30s, so the fleet-level bound never
trips, and the run dies on the outer wait instead. That is precisely the shape
[`test-per-shard-liveness-has-no-gate.md`](test-per-shard-liveness-has-no-gate.md) describes as
covered by nothing that gates - 20 watermarks frozen while instances kept completing.

**None of the four is classified, and the reason is a harness omission, not a hard problem.** The
soak did not pass `-Dchaos.diagnoseStallRecovery`, so every cycle aborted at its violation and not
one recorded whether the fleet recovered. Under the answer already in this file these firings are
*expected* to drain; that expectation is exactly what must not be assumed. The seeds are kept so the
question can be asked rather than inferred.

**The harness now asks it automatically.** `bin/torture-overnight.sh` passes the diagnostic on every
cycle, records `diag=ACTIVE|NOT-ENGAGED` so an ignored flag cannot pass for an engaged one, and
prints a drain verdict computed from the samples **after** the violation. It is deliberately not a
binary: `CLIMBED`, `CREEPING`, `FLAT`, `RECEDED` and several "cannot judge" answers are distinct,
because collapsing any pair reintroduces a specific wrong reading. The script header owns the set.
<!-- file-refs: N/A - the harness moved to branch test/overnight-torture-harness-v2; named here as the instrument that produced these runs, not as a file in this tree -->

**And it repeated this file's own instrument defect, in mirror image.** The classifier above once
called every drained run `FLAT`; the first version of this `drain=` verdict compared the first
sample of the whole run to the last, which calls every **wedge** `CLIMBED` - a run that raced to
97386, tripped the detector and never moved again still "climbed", from 12000. Same bug class,
opposite direction, and the dangerous one: it reports the interesting result as the boring one.
Caught by `bin/test-torture-overnight.sh`, whose `wedge` case fails against the old logic and passes
against the new. The lesson this file already records - a wrong verdict on a right number reads as a
finding - held for the second time in four days.
<!-- file-refs: N/A - the harness moved to branch test/overnight-torture-harness-v2; named here as the instrument that produced these runs, not as a file in this tree -->

## CLASSIFIED, 2026-09-03: the INSTANCE_STALL line is NOT the timing proxy the NO_PROGRESS line is

The soak's cycle 111 signature - `INSTANCE_STALL/NO_WORK_COMPLETED`, seed `6077035105695` - **replays
on demand on unmodified master**, and with per-instance telemetry it classifies as a live instance
holding work and completing nothing. That is a different answer from the one this file reached for
`NO_PROGRESS`, and the two must not be read together.

**Reproduction rate.** Two replays of the seed on master at `7a8a7f0c4`, both fired
`INSTANCE_STALL/NO_WORK_COMPLETED` on instance 0. The first is clean; **the second ran while a
`test-compile` was writing to the same worktree's `target/`, so count it as suggestive rather than
evidence** - it is recorded because suppressing a disturbed run is how a rate gets quietly inflated,
not because it stands on its own.

**Why every earlier sighting on this line was unclassifiable, and it was the instrument.** The
recovery diagnostic that demoted `NO_PROGRESS` logs FLEET consumed/started only. An
`INSTANCE_STALL` violation accuses ONE member, and a fleet that drains AROUND a wedged member drains
exactly like a healthy one - so the fleet line cannot classify an instance-level firing at all. This
is the same shape of gap as the one that kept this line open before the diagnostic was lifted into
`ChaosScenarioBase`: not a hard problem, a missing capability. `ProgressProbe#instanceProgressSnapshot`
now emits `<id>(live|down q= out= res=)` per member on every diagnostic poll, which is what produced
the reading below.

**The reading, and it is a wedge that never recovers.** Instance 0, live throughout, across **198
consecutive diagnostic samples** - the whole remainder of the run at a 2s poll:

- `res` (work results returned) frozen at `24337`, having reached it from `12624` then `21151`
- `out` (records out for processing) NOT frozen - climbing throughout, `100` in the final sample
- `q` (queued in shards) non-zero at times, so it is still being handed work
- final sample: `0(live q=6 out=100 res=24337)`

**And the fleet finished around it** - `consumed=100593/100000 done=true`, with two violations
recorded. That combination is the point: a wedged member and a healthy one are indistinguishable at
fleet scope, which is precisely why every earlier sighting on this line went unclassified, and why
"the backlog drained" must never again be quoted as though it settled an instance-level firing.

**An instance that keeps ACCEPTING work while returning none is not a bookkeeping artefact.** That
distinction is the whole value of the second counter: a phantom `numberRecordsOutForProcessing`
(the drift recorded in `bug-number-records-out-for-processing-is-a-plain-int.md`) would sit still,
because a phantom is not replenished. This one climbs, so the control loop is alive and taking work
while nothing comes back from the workers.

<!-- post-merge: checked-begin -->
**The instrument has one blind spot, found by REVIEWING it rather than by running it.** A restart of
the accused instance forges recovery in these tokens: `res` deliberately spans incarnations and is
never reset, and `out` is read from whichever `WorkManager` is current, so a member the conductor
kills and brings back shows `res` climbing on from its frozen value and `out` filling from a fresh
one - the exact shape read above as recovery, and `RESTART` carries weight 3 in this scenario. It
does not touch the reading above, which is instance 0 **live throughout** with no restart drawn
against it, and the detector itself is immune because it re-arms on the incarnation marker. It does
mean that until the token carries the incarnation, any FUTURE seed classified from these lines must
have them paired with the conductor's action log for that instance id. Adding the incarnation to the
token is the fix; astubbs/parallel-consumer#435 recorded the blind spot rather than closing it, and
`ProgressProbe#instanceProgressSnapshot` states the same limitation from the code's side.
<!-- post-merge: checked-end -->


**Ruled out, each cheaply and each worth not re-deriving:**

- **Phantom in-flight counter** - `out` climbs and oscillates, so it is being both incremented and
  decremented. A stuck counter cannot do that.
- **The key-order recorder blocking every worker** - `ChaosChurnStormIT` does not override
  `orderRecorder()`, so it is null in this scenario and no worker touches it.
- **A `ConcurrentModificationException` escaping the control loop** - the only occurrence in the run
  log is a NullAway *compiler warning* naming the class, not a thrown exception. Grepping the
  exception name across a build log finds the compiler talking about it; this file has now made that
  class of mistake often enough to be worth naming again.
- **Heavy-tail clustering alone** - `isHeavyKey` makes every 4000th record heavy, so there are ~25
  heavy records in a 100,000-record run. Ten workers cannot all be inside one 45s dwell at the same
  time from that supply. A REDELIVERY CHAIN of heavy records remains open and is not ruled out.

**What is still open, and it is the next experiment.** Why the workers return nothing. The control
loop is demonstrably alive, so this is not the control-thread wedge the detector's javadoc describes
as its prey. `bug-worker-future-swallows-framework-exceptions.md` predicts exactly this shape - a
framework exception inside `runUserFunction` goes into a `Future` nothing reads, the result never
reaches the mailbox, and the record silently leaves the pipeline - but nothing has yet shown that
firing here. A thread dump of instance 0 during the freeze is the cheapest next instrument, and the
seed makes one obtainable on demand.

## Two claims about the detector that were wider than the code, corrected the same day

Neither is the cause of the above; both were found while reading the detector to interpret it, and
both would mislead the next reader.

- **"Any returned work result re-arms it" is not what the code does - only a SUCCESSFUL result
  does.** The harness re-arms through `WorkManager#addSuccessfulWorkListener`, which only
  `onSuccessResult` fires. `onFailureResult` and the revoked-partition drop branch of
  `handleFutureResult` both return a work result and decrement the in-flight count while notifying
  nothing. So an instance whose work is all FAILING is, to this detector, indistinguishable from a
  wedged one. Not shown reachable in these scenarios - their user functions swallow interrupts and
  do not throw - so it is an assumption to keep honest, not a defect. A scenario that adds a throwing
  user function invalidates it. The claim was stated in `ProgressProbe#INSTANCE_STALL_BOUND` and
  repeated in `docs/testing.md`; both now say what the code does. The principle as stated in
  `docs/solutions/best-practices/a-timing-bound-used-as-a-correctness-gate-manufactures-its-own-evidence.md`
  is correct and is deliberately left alone - it is the implementation that falls short of it.
- **The bound's headroom arithmetic assumes a storm that ENDS.** It budgets an eager storm at 60s
  plus a 30s eviction horizon, 90s against a 150s bound. W1 leaves `useCooperativeAssignor` false and
  drives a membership change every 500-1500ms for the entire run, so its eager revocations are
  continuous rather than a bounded episode and that headroom is not established for this scenario.
  This is the transfer question
  [`test-no-progress-window-may-not-transfer-to-w1.md`](test-no-progress-window-may-not-transfer-to-w1.md)
  raises for the fleet-level window, one detector along. Settle it the way `REBALANCE_DWELL_BOUND`
  was settled, against the healthy peak - `getPeakInstanceStallMs()` already reports it on every run.
  **Note what the reading above does to the priority**: an instance that accepts work while returning
  none is not the merely-slow case a loose bound would excuse, so a re-calibration must not be
  allowed to quietly absorb it.

## Sighting, 2026-09-03 - recorded late, and its seed recovered from a CANCELLED run

`node bin/inflight.mjs codecov test ChaosChurnStormIT` records a **failure at `f75f4ee`**
(`feat/225-pc-built-producer`, 2026-09-03 05:20, 324.7s), which no ledger held. The failure text is
the outer wait rather than a gating detector - *"Condition with alias 'all messages consumed under
churn' didn't complete within 5 minutes"* - which is cycle 16's shape, not the `INSTANCE_STALL` one
above.

**Replay seed `166202700392495171`** (`CHAOS W1 churn storm: seed=166202700392495171`).

Two things about how it was retrieved are worth more than the sighting itself:

- **`gh run list` finds nothing, because the CI run was CANCELLED, not failed.** A later push
  cancelled it by concurrency group while the chaos job was mid-flight; codecov had already taken the
  test's outcome. So a test failure can be recorded with **no failed run to find**, and any search
  that filters on `conclusion=failure` misses it entirely. The run id is `33717741761` and the log
  came from `gh api repos/.../actions/runs/<id>/logs`, which still serves a cancelled run's archive.
- **Because the job was cancelled, treat this one as WEAK evidence.** A runner being torn down can
  starve a fleet past a 5-minute cap, so the timeout is not attributable. It is recorded for the seed,
  not for the verdict.

This is the rule about recording a sighting before the PR that saw it merges, missed: astubbs#426 had
already merged by the time anyone looked. The seed survived only because the archive outlives the
run listing.

## Sighting, 2026-09-04 - on a pom-only PR, and the second signature in one CI run

`ChaosChurnStormIT.churnStormMeetsSlosAndBalancesLedger` errored after 331s on the `Chaos Pain
Suite 4/4` shard of astubbs/parallel-consumer#445, a dependency change touching nothing but pom files
and one shell self-test - so that branch cannot be the cause, which is the same control this file's
earlier entries rely on.

**Replay seed `5650361238717170909`** (`CHAOS W1 churn storm: seed=5650361238717170909`).

Recorded rather than diagnosed. What makes it worth keeping is that it is a fresh reproducer for the
line this file classifies above as a real non-recovering wedge, and it arrived on an unrelated branch
within hours of that classification. Replaying it with `-Dchaos.diagnoseStallRecovery=true` and the
per-instance telemetry `ProgressProbe#instanceProgressSnapshot` emits is the cheap next step: if its
stalled instance also holds work while its completion count stays frozen, that is a second seed for
the wedge rather than a second timing proxy.

**The same run also failed `RegistrationRaceStaleResidentIT`**, which is already carried in
`test-untracked-ci-flakes.md`. `bin/inflight.mjs codecov test` places that failure alongside one on
an unrelated branch nine minutes later and passes on three other branches in the same window, so it
is master-state rather than either branch's doing. Noted here only because the two arriving together
is what a reader of this run's checks will see.

## DIAGNOSED, 2026-09-07: the instance-stall line is worker saturation by stale heavy dwells under eager rebalance churn - the control loop is healthy

The thread dump the `## CLASSIFIED, 2026-09-03` section asked for has been taken, and it overturns
that section's reading. The samples there were right; the sentence "a wedge that never recovers"
was not. Nothing in PC is stuck. The accused member's ten workers are all inside the scenario's own
45-second heavy dwell, most of them on records whose partition was revoked while they slept, and
ordinary records queue in the executor behind them until they too go stale.

**How the seed behaves on master `9999144b5`.** Seed `6077035105695` replayed three times under
`-Dchaos.diagnoseStallRecovery=true`, on a 32-core box at load ~2 with nothing else running: green
every time, ~105s each, `maxInstanceStall` 52.9s, 53.0s and 53.0s - the schedule is deterministic
to the second. **The seed reproduces the frozen shape every time. It does not reproduce the
firing**, because the run finishes about 46s into the freeze and the bound is 150s. The 2026-09-03
replays fired only because their tail outlasted the bound; that run's own record says `done=true`,
so it finished too. The only core change between the two trees is a `volatile` on
`lastCommitTime` and a confinement assertion on the retry-queue iterator (astubbs#433), neither
of which can shorten a tail.

**The frozen window IS the tail.** In every replay the fleet's consumed count has already passed
100,000 when instance 0's `res` freezes; the wait that remains is for the last few keys. In that
window *every* member's `res` is frozen - there is nothing left to complete. Instance 0 is singled
out by the detector only because it is the one member the conductor never stops (one `Starting
instance 0`, no stop, in the whole timeline), so its stretch is the longest.

**What the dump shows**, taken 20s into the freeze on instances 0, 10 and 12 by the new
`-Dchaos.instanceStallDumpAfterSeconds=20` (a 150s default keeps a gating run's dump at the firing
and nowhere else - the two thresholds are then EQUAL, so the firing sample trips both branches and
the sampler takes one dump for it, not two, which
`InstanceStallProbeIT.takesOneThreadDumpPerFiringInTheDefaultConfiguration` counts):

- all ten `pc-pool-*-PC-<id>` workers `TIMED_WAITING` in `ChaosScenarioBase.newInstance`'s heavy
  branch - the `Thread.sleep(Math.min(left, 1_000))` loop - on every one of the three instances;
- `pc-control-PC-<id>` parked in `processWorkCompleteMailBox`, waiting for results that are not
  coming; `pc-broker-poll-PC-<id>` in `Selector.select`. The control loop is idle and healthy.
- instance 0's engine counters at the same instant: `incompleteOffsets=2 recordsInShards=2
  parkedForRetry=0`, against `out=17` climbing to `22` two samples later. **At least fifteen of the
  records it had out belonged to partitions it no longer owned.**

**The mechanism, and it is arithmetic rather than chance.** The scenario uses the eager assignor
(it never sets `useCooperativeAssignor`), so every rebalance revokes a member's whole assignment:
instance 0 logged 28 `Partitions revoked` lines in the 50s window, one every ~2s. Each revoke bumps
the epoch under every dwell in flight, so a heavy record's result is dropped as stale when its
sleep ends and the record is redelivered to the partition's next owner - which starts a fresh 45s
dwell while the old one keeps sleeping (the dwell is deliberately non-interruptible). A 45s dwell
against a ~2-3s rebalance period spawns fifteen to twenty concurrent copies per heavy record; 25
heavy records against 160 worker slots fleet-wide saturates them. Ordinary records are then
dispatched into an executor queue behind sleeping workers (`out` reaching 30 on a 10-worker
instance is that queue), and by the time a worker frees they are stale too: `out` drops 30 to 15
in one sample with `res` unmoved, which is the skip path, not the success path. Progress happens
only in rebalance lulls - the one 6s gap between revokes in the replay-2 tail is where 26 of its
last 30 consumptions landed.

**Ruled in and out, against the list the CLASSIFIED section left:**

- `bug-worker-future-swallows-framework-exceptions.md` - **refuted here.** A swallowed framework
  exception leaves a worker idle in the pool's `take()`; every worker in the dump is running user
  code.
- "a REDELIVERY CHAIN of heavy records" - **confirmed**, and it is the whole explanation. The
  supply arithmetic that ruled out clustering (25 heavy records cannot occupy 160 workers) omitted
  the multiplier.
- the control-thread wedge, the phantom counter, the order recorder - stayed ruled out.

**What this makes the detector.** `INSTANCE_STALL/NO_WORK_COMPLETED` names its prey as "this
instance's control loop is holding work and finishing nothing". Here the control loop is finishing
everything it is given; the workers are busy in user code. On this scenario the detector is
therefore a timing proxy for the length of the tail - the same verdict this file reached for
`NO_PROGRESS` - and it fires when churn keeps the heavy records stale for longer than 150s. Every
CI firing on record fits: instance 42, 14 and 0 were live members with work out late in a run.

**What is still open, 2026-09-07.**

- **The detector could not tell workers-busy from workers-idle - closed the same day.** A member
  holding work with any worker running user code is working, not stalled: one long function
  freezes the count, and PC's backpressure counts records rather than workers, so a free worker
  beside a busy one proves nothing. Only a member holding work with NO worker in user code has
  results with nobody, and that is PC's. `ProgressProbe` now reads the `-PC-<id>` worker threads'
  own stacks (a worker between tasks sits in `ThreadPoolExecutor.getTask`) and asks before it
  counts: a working member re-arms the clock on every sample and is reported past the bound as a
  non-gating `INSTANCE_BUSY_IN_USER_CODE` observation; the `INSTANCE_STALL` violation is reserved
  for nobody-in-user-code. The first cut accused a member with any idle worker, and the seed
  `1630088991107806597` replay shows why that is wrong: its instance 5 was dumped with eight
  workers in the dwell, two parked between tasks, one incomplete offset, and its count frozen -
  a working member with spare hands and nothing to hand them, which that rule would have accused
  at the bound. (The commit that made the change cited nine-of-ten threads instead; that was a
  miscount in the summarising script, and every dump in both replays shows ten. The correction
  stands on instance 5.) `InstanceStallProbeIT` pins both halves and the count. So an `INSTANCE_STALL` red is
  once again a claim about PC - and every sighting recorded above predates the rule, so read them
  as busy members. One has been replayed under it: seed `6077035105695` drew its long tail - 198
  diagnostic samples, the same count as the CLASSIFIED run, instance 0 frozen for six and a half
  minutes with up to 88 records out - the run the old rule failed as a wedge. Under the rule it
  stayed green, dumped instances 0, 10 and 12 at 20s with all ten workers in the dwell, and
  reported instance 0 once as `INSTANCE_BUSY_IN_USER_CODE` past the bound.
- **Whether the amplification is a product concern.** At-least-once plus eager rebalances plus
  records longer than the rebalance period multiplies load by design; PC already skips stale work at
  dispatch. The cooperative-sticky assignor is the standard answer, and the control arm below
  measures how much of the tail it removes on this seed.

**Control arm, same seed, one term changed: the cooperative-sticky assignor.** A scratch edit
setting `useCooperativeAssignor(true)` on the scenario's instance config, run once, then reverted -
it is not a change this file proposes to the scenario, whose eager churn is deliberate. Under it a
rebalance revokes only the partitions that move, so the prediction was fewer stale dwells, a smaller
`out`, fewer duplicates, and a tail no longer than one honest heavy dwell. All four held:

| | eager (replay 6) | cooperative (replay 7) |
|---|---|---|
| `Partitions revoked` on instance 0 in the tail | 28 | 3 |
| workers in the heavy dwell at the 20s dump, instances 0 / 10 / 12 | 10 / 10 / 10 | 8 / 1 / 4 |
| instance 0 `out` at the dump | 17, climbing to 22 | 8, climbing to 9 |
| `maxInstanceStall` | 53.0s | 40.1s |
| duplicates in the ledger | 286 | 210 |

The 40s that remains is the last heavy records finishing their one legitimate 45s sleep, which is
the tail the scenario builds on purpose. The 13s extra above it in the eager arm, and the
three-to-ten-fold worker occupancy, is the amplification. Whole-assignment revokes are the term
that produces it.

**Same-defect sweep, 2026-09-07: the two other recorded seeds show the same shape.** Both replayed
once on the same tree with the 20s early dump, both green, and every dumped member across the two
runs was a working member, not a stalled one:

| Seed | Where it came from | Run | Peak instance stall | Dumps | Workers in the dwell at each dump |
|---|---|---|---|---|---|
| `1630088991107806597` | the CI-hunted seed that went red twice in three CI runs | 89s | 66s | 5 members | 10/10 on four of them; 8/10 on instance 5, with 2 parked between tasks and one incomplete offset |
| `5650361238717170909` | the 2026-09-04 sighting on a pom-only PR | 341s | 84s | 11 dumps, 6 of them instance 0 | 10/10 on every one |

The long run is the more instructive. Instance 0 was dumped six times over three minutes, each a
separate frozen stretch, holding `incompleteOffsets` of 759, 550, 555, 431 and 230 on successive
dumps with `recordsInShards` to match - hundreds of records queued in its shards behind ten workers
asleep in the dwell, draining a little between stretches. That is what a member looks like when it
keeps being handed whole partitions' backlogs under churn: the same mechanism, with a longer tail
because there was more to re-ingest. The Class 2 lag bound also tripped once in that run (154s
against 150s), which is the same tail seen from the offset side. Neither run fired the gating
detector, and neither would have told anyone anything without the dump.

Instance 5 on the first seed is the case that matters for the detector: a member holding work, count
frozen, with two workers parked between tasks - spare hands and nothing to hand them, because the
records it holds are on the eight busy ones. A rule that accuses on "a free worker beside held work"
accuses it; the rule that lands with the stacked follow-up accuses only nobody-in-user-code.

## Sighting, 2026-09-07 - the `ZOMBIE_MEMBER` arm again, 4% over its bound

<!-- post-merge: checked-begin -->
`ChaosChurnStormIT.churnStormMeetsSlosAndBalancesLedger` failed on the `Chaos Pain Suite 4/4` shard
of astubbs/parallel-consumer#468, on the equality change, with the same arm as the fourth sighting
above:
<!-- post-merge: checked-end -->

    [chaos-probe] VIOLATION: ZOMBIE_MEMBER/REBALANCE_BLOCKED: group 'group-1-1645296212' dwelling in
    PreparingRebalance for 15s (bound 15s) - a member is not answering the rebalance
    (protocol-unresponsive)
    [chaos-probe] peaks: maxRebalanceDwell=15632ms maxDrainDuration=11664ms
                         maxLagStagnation=50717ms maxInstanceStall=0ms

**Replay seed `1053013618367208111`** (`CHAOS W1 churn storm: seed=1053013618367208111`).

**Recorded, not diagnosed, and the branch is a weak suspect on a stated mechanism rather than on
"looks unrelated".** That PR's commit deletes `WorkContainer.equals`/`hashCode` so equality becomes
identity. Nothing on the rebalance path consults either: the shard's conditional removal is
`Map.remove(key, value)` whose semantics are unchanged from the `Residency` token the same branch
carried through a green run of this suite one commit earlier, and the only other collection of
containers in the engine (`ExternalEngine.holdingDispatchPermit`) was already identity-keyed. The
one behaviour that does move is the per-scan `slowWork` `HashSet`'s de-duplication, which feeds a
rate-limited warning and nothing else.

`maxInstanceStall=0ms` also separates this from the line diagnosed above: no member was stalled
holding work. It is the rebalance dwell alone, over its bound by 632ms of 15000 - the tail shape the
`ci-disabled-jobs-and-runner-load.md` confound predicts, not a wedge.

## Sighting, 2026-09-08 - the outer wait again, with nothing gating and the Class 2 observation firing all over the topic

<!-- post-merge: checked-begin -->
`ChaosChurnStormIT.churnStormMeetsSlosAndBalancesLedger` errored after 345.8s on the `Chaos Pain
Suite 4/4` shard of astubbs/parallel-consumer#471, at head `33906f782`. The failure is the outer
Awaitility wait, not a detector:

    failure: ConditionTimeoutException: Condition with alias 'all messages consumed under churn'
    didn't complete within 5 minutes
    [chaos-probe] peaks: maxRebalanceDwell=4499ms maxDrainDuration=13543ms
                         maxLagStagnation=150030ms maxInstanceStall=0ms

**Replay seed `984595272001816748`**:

    ./mvnw -Pci -pl parallel-consumer-core -am verify -DskipUTs=true \
      -Dincluded.groups=chaos -Dexcluded.groups= -Dchaos.seed=984595272001816748

Job: <https://github.com/astubbs/parallel-consumer/actions/runs/34178467617/job/101912551516>.

**Same signature as the 2026-09-03 sighting - and this one is not weak evidence.** That entry says
outright that its cancelled job makes the timeout unattributable. This job ran to completion on a
normal PR shard, so the five-minute wait genuinely expired with the fleet still short of its records.

**No gating detector fired.** What fired is `CLASS2_STALL/LAG_STAGNATION`, fifty-one times, over
twenty-three distinct partitions of the run's one topic - the observation that stopped gating on
2026-08-25 because it cannot separate a busy fleet from a wedged one. `maxInstanceStall=0ms`
separates this from the worker-saturation line diagnosed above on 2026-09-07: no member was accused,
because no member was frozen while holding work. So the two instruments this file has spent a month
calibrating both read clean, and the run still failed.

**That combination is exactly the per-shard gap this file already names**, and the observation's own
text names it too: watermarks stagnant across most of the topic while every instance keeps completing
is covered by nothing that gates - `test-per-shard-liveness-has-no-gate.md` owns the question. This
is the first seed on the line that pairs a clean per-instance reading with a real outer-wait failure,
which makes it the better replay target than the ones captured for the saturation line: replay it with
`-Dchaos.diagnoseStallRecovery=true` and the per-instance telemetry, and if the fleet is completing
throughout while the aggregate never reaches the count, the gap is demonstrated rather than argued.

**Recorded, not diagnosed, and the branch is argued against on a mechanism.** The merge that produced
this head changes documentation plus one javadoc block in `CommitResponseTimeoutSoakIT`. The branch as
a whole (`git diff origin/master...33906f782`) touches no main code at all: its Java is that one new
scenario, which carries the `soak` tag and is excluded from the integration lane by this branch's own
pom and wrapper fix, plus one unit test in `QuarantinedAnnotationContractTest`. Nothing it carries is
loaded by the chaos lane, so it cannot reach `ChaosChurnStormIT`.
<!-- post-merge: checked-end -->

## Sighting, 2026-09-08 - a `NO_PROGRESS` firing that RECOVERED, on a local replay with the instance reading clean throughout

Produced as a by-product of the instance-stall load arm recorded in
[`bug-857-family.md`](bug-857-family.md) ("2026-09-08: the load arm..."), on seed
`5650361238717170909` - the seed this file's 2026-09-04 entry recorded from a pom-only PR. It is
logged here because it belongs to a **different detector** from the one that experiment was about,
and reading the two together is the mistake this file's own head warns against.

    VIOLATION: NO_PROGRESS: fleet consumed count stuck at 93487/100000 for 30s (bound 30s)

**It recovered.** The replay carried `-Dchaos.diagnoseStallRecovery=true`, so the fleet ran on past
detection, and consumption resumed: `93487` at the firing to `101070/100000` at teardown. That is
the *drains* branch of the deciding experiment
[`test-no-progress-window-may-not-transfer-to-w1.md`](test-no-progress-window-may-not-transfer-to-w1.md)
states - "Drains -> calibration; stays flat -> this is the fleet-level stall the family has been
hunting". **That note owns this question**; what is added here is one seed's answer, and its
outstanding count at the firing was **6513 records against a `TAIL_SLACK` of 500**, larger than every
row in that note's table.

**The run still FAILED, and not on any detector.** It ended on the outer Awaitility wait with
`done=false` despite `consumed=101070/100000` - consumed counts deliveries including duplicates,
while the scenario's completion predicate also requires the ledger to cover every expected key, and
it never did (`inFlight` 96-102 at the end). 69 non-gating `CLASS2_STALL/LAG_STAGNATION`
observations, `maxLagStagnation=151439ms`, `maxInstanceStall=0ms`. That is the same pairing as this
file's other 2026-09-08 sighting - a clean per-instance reading beside a real outer-wait failure -
which is the per-shard gap
[`test-per-shard-liveness-has-no-gate.md`](test-per-shard-liveness-has-no-gate.md) owns.

**Its own loaded twin passed in a quarter of the time** (136.5s against 531.6s, same seed, same
tree), so this seed's outcome is not deterministic and a single replay of it settles nothing.

**And the autopsy printed `violations (0)`** with the `NO_PROGRESS` line in the same log - the
reporting defect
[`test-chaos-autopsy-omits-fleet-violations.md`](test-chaos-autopsy-omits-fleet-violations.md)
records, reproduced here rather than newly found.

**Recorded, not diagnosed.**

## Sighting, 2026-12-19 - the outer wait again, on the first run against the `apache/kafka` broker image

<!-- post-merge: checked-begin - names astubbs#290 as the branch the sighting came from, which stays
     true once that work has landed -->
`ChaosChurnStormIT.churnStormMeetsSlosAndBalancesLedger` errored after 322.2s on the `Chaos Pain
Suite 4/4` shard of astubbs/parallel-consumer#290, at head `7d2f216bb` (CI built the merge ref
`d47a78632`). The failure is the outer Awaitility wait, not a detector:

    failure: ConditionTimeoutException: Condition with alias 'all messages consumed under churn'
    didn't complete within 5 minutes
    [chaos-probe] peaks: maxRebalanceDwell=9970ms maxDrainDuration=19802ms
                         maxLagStagnation=155368ms maxInstanceStall=0ms

**Replay seed `8648786464029030083`**:

    ./mvnw -Pci -pl parallel-consumer-core -am verify -DskipUTs=true \
      -Dincluded.groups=chaos -Dexcluded.groups= -Dchaos.seed=8648786464029030083

Job: <https://github.com/astubbs/parallel-consumer/actions/runs/50462581632/job/155705555203>.

**Same signature as the two earlier outer-wait sightings** (2026-09-03 and the first 2026-09-08
entry): `violations (0)`, 47 non-gating `CLASS2_STALL/LAG_STAGNATION` observations over 24
distinct partitions, one `INSTANCE_BUSY_IN_USER_CODE` observation (instance 0 holding
`outForProcessing=19` for 150s with all ten workers in user code), and `maxInstanceStall=0ms`. The run
summary reported `consumed=100712` against the 100000-record target, so as in the 2026-09-08 local
replay the count counts deliveries and the ledger, not the total, is what fell short. The job ran to
completion on a normal PR shard, so this is not the cancelled-runner weak evidence of 2026-09-03.

**What is new is the broker, and that is why the cause is OPEN rather than argued away.** This was
the branch's first CI run after merging master, and the first run of the chaos lane on the
`apache/kafka` image astubbs#290 introduces (`apache/kafka:3.9.2` for the default `kafka.version`,
replacing `confluentinc/cp-kafka`). The branch touches no main code - its Java is the broker-image
derivation in `BrokerIntegrationTest`, a new `BrokerImageTest`, and test utilities - so the product
is not a suspect; the broker under the test is. Against that: the next head, `6e676c0ba`, a
one-test change, passed this scenario on the same image in 99.0s (`node bin/inflight.mjs codecov
test churnStormMeetsSlosAndBalancesLedger`), and this file already records the same signature on
`cp-kafka` three times. So **image versus pre-existing flake is not established**, and one red plus
one green on the new image is not a rate.

**The open question, and the experiment that settles it:** replay this seed on both images, same
tree, same box - `cp-kafka` (the pre-astubbs#290 tree, or this branch with the image derivation
pointed back) and `apache/kafka:3.9.2` - several times each, since this file's 2026-09-08 local
replay showed one seed's outcome is not deterministic. Red only on `apache/kafka` points at the
image; red on both is the per-shard gap `test-per-shard-liveness-has-no-gate.md` owns, with a new
seed.

The same CI run's `Chaos Pain Suite 3/4` failure is unrelated and infrastructure: the Maven wrapper's
distribution download got HTTP 429 from Central before any test ran.

**Recorded, not diagnosed.**
<!-- post-merge: checked-end -->

## ANSWERED for this seed, 2026-12-23: the image swap did not make it fail - it fails at a similar rate on both brokers

The experiment the 2026-12-19 sighting above asked for, run on one local box. Seed
`8648786464029030083` was replayed on both trees, alternating arm by arm, one run at a time, and
only `ChaosChurnStormIT` ran in each invocation:

- **New arm**: `e1b785296`, the squash of astubbs/parallel-consumer#290. Broker
  `apache/kafka:3.9.2`, in KRaft mode.
- **Old arm**: `844461b75`, its parent. Broker `confluentinc/cp-kafka:7.9.0`, in ZooKeeper mode,
  since `requiresKraft` is false below CP 8.

The two commits differ only by that PR. Its broker change is a bundle rather than one term: the
image, ZooKeeper to KRaft, the `org.testcontainers.kafka.KafkaContainer` class, and
`auto.create.topics.enable=false`. This experiment cannot separate those terms, and it did not need
to.

    ./mvnw --batch-mode -Pci -pl parallel-consumer-core -am verify -DskipUTs=true \
      -Dincluded.groups=chaos -Dexcluded.groups= -Dit.test=ChaosChurnStormIT \
      -Dfailsafe.failIfNoSpecifiedTests=false -Dchaos.seed=8648786464029030083

| Arm | Outer-wait failures | Passing runs | Failing runs |
|---|---|---|---|
| `apache/kafka:3.9.2` | **4 of 12** (runs 1, 2, 5, 6) | 66.4-68.9s | 330.9-345.4s |
| `cp-kafka:7.9.0` | **3 of 12** (runs 1, 2, 6) | 67.2-69.7s | 330.4-349.8s |

The conditions: an Apple M2 Pro with 12 cores, Docker Desktop, and JDK 17. The build is shared by
both arms. Run k of one arm always ran next to run k of the other.

**Every failure is the CI sighting's signature, on both brokers.** Each one is the same
`ConditionTimeoutException` on `all messages consumed under churn`, with the same readings:

- `violations (0)`, with no gating detector firing.
- 46-48 non-gating `CLASS2_STALL/LAG_STAGNATION` observations over 23-24 distinct partitions. CI
  had 47 over 24.
- `maxLagStagnation` of 150.5-152.3s and `maxInstanceStall=0ms`.
- `consumed` at or near the 100000 target, so the ledger, not the count, is what fell short.
- `INSTANCE_BUSY_IN_USER_CODE` on instance 0 in four of the seven failures, on both arms. CI had
  the same observation on the same instance.

**The outcome is bimodal, and the image does not choose the mode.** Every run either passed in
about 67s, with `maxLagStagnation` near 39s, or failed at the five-minute wait. There was nothing
in between, and the two arms' passing times overlap to within a second. The seed's schedule is
fixed, so something outside it chooses the mode. This file's 2026-09-08 local replay already
showed that one seed's outcome is not deterministic.

**What chose the mode is suggested, not established.** The box was not idle: other sessions' work
was running on it, including containers I did not start. The runner started recording the 1-minute
load average only from pair 2:

- Pair 2 failed with the load starting at 20.8 and 33.6. Pair 1's was not recorded, but the box
  read 20.6 (15-minute 24.9) just after it.
- Pair 6 failed starting at about 12.
- In pair 5, the new-image run failed at 11.5, then the old-image run passed at 10.6.
- The other passes started at 6.2-10.2, except one that started at 15.7 and passed.

Failures also bunched in time rather than spreading across the sequence. That points at ambient
load, which is the confound this file's head already names. But the load was observed, not
controlled, so no dose-response is claimed. `bin/exp-instance-stall-load-versus-idle.sh` is the
controlled instrument if that question is worth asking.

**What this establishes, and what it does not:**

- At 12 runs a side, 4 against 3 is no detectable difference between the brokers. The old image
  reproduces the CI failure exactly, so the image change was **not necessary** for it. This answers
  the open question in the 2026-12-19 entry as "pre-existing flake on this seed", which is the
  per-shard gap `test-per-shard-liveness-has-no-gate.md` owns.
- It **cannot rule out** a small effect of the image on the rate. Twelve runs a side would not
  separate rates that differ by a few tens of percent.
- It used one seed. It also says nothing about the hosted runner's conditions beyond the fact that
  the failure does not need them.

**An instrumentation note for whoever repeats this.** `BrokerIntegrationTest`'s
`Using Kafka broker image:` INFO line did not appear in any local run's output, so the log alone
cannot prove which broker ran. The image was proven instead by sampling `docker ps` every 10s
during each run, and every run showed exactly its own arm's image. The seed was proven by the
scenario's own `CHAOS W1 churn storm: seed=` line, which appeared in every run.

**Recorded, not diagnosed.** The note stays open: the seed still fails on master's image, and the
cause behind the bimodality is unexplained.
