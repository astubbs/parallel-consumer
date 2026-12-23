# Workflows - one line each

What each file is, so you can pick the right one without opening every one of them. The detail lives in
[`docs/ci.md`](../../docs/ci.md); each workflow's own header carries the reasoning behind it.

**The three `claude*` files are the confusing ones**, because the names do not separate them and
`claude-code-review.yml` is the one that does **not** review. One judges, two review - and the
gate's human half is a fourth file, `human-lgtm.yml`, with a fifth, `human-lgtm-reask.yml`, to re-run it:

| File | Runs when | What it is |
|---|---|---|
| `claude-code-review.yml` | every PR push | **the gate** - judges, never reviews. Produces the required check `claude-review` (an automated review happened) |
| `human-lgtm.yml` | every PR push | **the human half of the gate** - produces the separate required check `review: human LGTM` (the owner said so) |
| `human-lgtm-reask.yml` | every review submitted, edited or dismissed | **re-runs the human half** - re-runs `human-lgtm.yml`'s run for the PR head so the check reads the new review, with no hand re-run. Judges nothing itself |
| `claude-code-review-dispatch.yml` | `workflow_dispatch` | **the dispatched reviewer** - packaged procedure, takes a `focus` steer, cannot open inline threads |
| `claude.yml` | an `@claude` comment | **the comment reviewer** - same tools, free-form, and the only route that can open inline review threads |

Ask by comment when you want findings that block a merge; dispatch when you want the packaged
procedure or a steer. Why, and the gate's exact contract: [`docs/ci.md`](../../docs/ci.md).

## All workflows

| File | One line |
|---|---|
| `cancel-closed-pr-runs.yml` | Cancels in-flight runs for a PR once it closes, so a dead PR stops burning runners. |
| `chaos-pain.yml` | On-demand seeded chaos hunts for the stall bugs, `workflow_dispatch` with `seed`/`reps`. Self-hosted high-CPU lane. |
| `check-dependencies.yml` | Blocks a stacked PR until the PR it says it `depends on #N` has merged. |
| `claude-code-review-dispatch.yml` | The dispatched code reviewer - the expensive half, run when somebody asks for it. |
| `claude-code-review.yml` | The review gate. Invokes no Claude and costs nothing. What satisfies it: [`docs/ci.md`](../../docs/ci.md), stated once there. |
| `claude.yml` | Answers `@claude` comments, and reviews when asked to - the only route that can raise inline review threads. |
| `human-lgtm.yml` | The human half of the review gate, `review: human LGTM`. Runs on `pull_request` only. |
| `human-lgtm-reask.yml` | Re-runs `human-lgtm.yml`'s run when a review lands, so an owner's LGTM turns the check green without a hand-run re-run. Holds `actions: write` and checks nothing out. |
| `dependency-audit.yml` | Scans the **whole** resolved dependency tree for CVEs. On demand and weekly, because a new advisory needs no push to arrive; the per-PR half is the `deps: whole-tree CVE scan` step of `maven.yml`'s `scan: repo`, and the two are the only places OSS Index is switched on. |
| `kafka-version-matrix.yml` | The published jar run on every Kafka 4.x minor's latest patch plus the newest `kafka-clients`, versions resolved from Central at run time. Weekly, on dispatch, and on PRs that edit it or its lane script; deliberately not required. |
| `maven.yml` | The main build: unit, integration and performance suites, static analysis (Infer and SpotBugs, batched as `static: analysis`), and duplicate detection, dependency review and the whole-tree CVE scan (batched as `scan: repo`). PR-scoped PIT is `Mutation Tests (PIT, PR-scoped)` - advisory, and its own job: a required check must not wait on a non-gating lane whose runtime is bimodal. |
| `mutation-full-sweep.yml` | The whole-repo PIT mutation sweep - nightly, plus on demand. Too slow for a PR. Self-hosted high-CPU lane, plus a hosted trial arm. |
| `publish.yml` | Publishes to Maven Central on every push to `master`; the pom version decides snapshot or release. |
| `quarantine-lane.yml` | Runs the quarantined tests separately, so known-flaky tests neither block nor disappear. |
| `release.yml` | Cuts a release. `workflow_dispatch`, and deliberately the most dangerous button here. |
| `repo-hygiene.yml` | Always-on repo checks, every `bin/check-*` gate and self-test by glob - copyright headers against the fork policy, the quarantine registry, the release-documentation data, shell hazards, one pinned version per GitHub Action, expiring the pom's temporary CVE exclusions - and the PR-body gates that were `pr-checklist.yml`: the template checklist must be present and every box resolved, issue and file references must resolve, a changelog entry cites an issue, a roadmap-carrying PR moves its stage - plus `shell: macos`, the one lane not on `ubuntu-latest`: it runs the shell self-tests and a `bash -n` sweep against Apple's bash 3.2, where GNU-only constructs fail silently. |

## One required check is not in this directory

**`CodeQL` is a required status check that no workflow file here produces**, so grepping the YAML
for a red check's name works for every context except that one - this paragraph is what the search
lands on instead. It is GitHub's code-scanning default setup,
configured in repository settings rather than in the tree; `gh api
repos/astubbs/parallel-consumer/code-scanning/default-setup` is what answers for it. Do not add a
`codeql-analysis.yml` to fix the asymmetry - the two setups are mutually exclusive, and what that
trade costs is in [`docs/ci.md`](../../docs/ci.md).

## Two conventions that will bite you

- **Job names are an API.** `claude-review`, `review: human LGTM`, `Check PR Dependencies`,
  `repo: hygiene` and the `maven.yml` suites are required status checks matched **by name** in the
  master ruleset. Rename a job and the ruleset silently stops being satisfied by anything - it does
  not fail, it just never passes. `shell: sigpipe` and `workflows: action versions` were two such
  names, folded into `repo-hygiene.yml`'s single `repo: hygiene` lane; `Copyright header check`,
  `quarantine: audit` and `docs data: audit` followed them there, and until the ruleset drops those
  three contexts they are required names no job produces -
  [`docs/inflight/ci-fewer-jobs-ruleset-edits.md`](../../docs/inflight/ci-fewer-jobs-ruleset-edits.md)
  carries the edit. See [`docs/ci.md`](../../docs/ci.md) for the detail.
- **Most of these run PR-authored code.** A `pull_request` job checks out the PR, so anything it
  executes is whatever the PR says it is. That is why the review jobs hold no write scope, and why
  `actions: write` lives alone in a job that checks nothing out. See "The reviewer runs PR code"
  in [`docs/ci.md`](../../docs/ci.md) before adding a permission to any of them.
