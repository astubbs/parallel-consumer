#!/usr/bin/env node
// Copyright (C) 2026 Antony Stubbs and contributors
//
// THE FRONT DOOR for this repo's in-flight tooling. One command an agent has to know, with a help
// list that names the others, instead of N scripts in bin/ that it has to already know to reach for.
//
// WHY A FRONT DOOR AT ALL. The failure this fixes is not that the tools are missing - it is that an
// agent that cannot name the tool uses `git grep` on the working tree and gets a false negative with
// the authority of a completed check. bin/lib/prior-art.mjs's header carries the measurement: 580 of
// the 901 documents under docs/ exist ONLY on unmerged branches, so the habitual search sees a third
// of the corpus. A tool nobody reaches for is indistinguishable from a tool that does not exist.
//
// WHY WE BUILD RATHER THAN ADOPT, for the part this covers. Backlog.md is the one surveyed tracker
// that keeps state in the working tree and reconciles it across branches, so the cross-branch READER
// is genuinely a thing that ships - docs/plans/2026-09-01-001-investigate-beads-comparison.md, §10,
// owns that finding and the correction it forced. What does NOT ship anywhere is the rest of this
// surface, and in Backlog.md's case that is not an omission but a decision: GitHub Issues sync and a
// lifecycle hook system were both proposed there and both closed NOT_PLANNED by its maintainer as
// out of scope. So this front door is deliberately not a tracker. It is the layer above one.
//
// ADDING A TOOL IS ADDING A ROW to COMMANDS below - the same move bin/lib/source-patterns.mjs makes
// for rules. A tool reachable only by knowing its filename is the state this file exists to end, so
// a new tool that is not in this table is not finished.
//
// AND YOU ARE MEANT TO ADD ONE. If you needed an answer and had to get it some other way, that is a
// gap in this tool and you are holding the only evidence of what it was - patch it rather than
// working around it or writing a script beside it. Migrate query-shaped shell scripts in here
// opportunistically as you touch them (`worktree-status.sh`, `issue-index.sh`, `todo-index.sh` are
// the standing candidates); scripts that DO something rather than answer something - the builds, the
// deploys, the check-* gates - stay shell, and bin/AGENTS.md owns those. docs/inflight-tool.md, "If
// it does not answer your question, change it", carries the full guidance and the three invariants.
//
// THIS IS THE ONLY FILE HERE THAT MAY SET THE EXIT CODE, and it does so once, at the bottom. The
// libraries return findings; the views render them; the exit code is a fact about a process and
// belongs at the process boundary. A library that exits has decided something that is not its to
// decide - and cannot then be called by a self-test, which is how the first cut of this split was
// caught.
//
// IT SETS process.exitCode AND NEVER CALLS process.exit(). Node writes to a PIPED stdout
// asynchronously, and process.exit() drops whatever is still queued - so a page over 64 KiB read
// through `$(...)` or a pipe arrived cut off at exactly 65536 bytes, mid-line, with exit 0. The
// session-start hook captures `docs index` that way and lost its plans section to this before
// anything noticed; `the-front-door-drains-a-large-page-before-exiting` in bin/test-inflight.mjs
// holds the line. Setting exitCode lets the event loop drain and exit on its own, which is the
// same exit code by a route that cannot truncate.
//
// NOT A GATE, and deliberately not named `check-*`: bin/AGENTS.md grants that prefix to the review
// agent by pattern, and this reaches the network through `gh`.
//
// EXIT CODES: 0 ran (whatever it found), 2 cannot run - including a usage error. Self-test:
// bin/test-inflight.mjs.

import { realpathSync } from 'node:fs'
import { fileURLToPath } from 'node:url'

import { perfReport, perfStart } from './lib/perf.mjs'

import { INVALIDATING_WARNINGS, baseline, firstAddedDates, freshnessWarnings, refTips } from './lib/git.mjs'
import { cacheClear, cacheStatus, knownCaches } from './lib/cache.mjs'
import { corpusIndex, drift, findNotes, numbersByValue, prsByBranch, stranded } from './lib/notes.mjs'
import { DOC_AREAS, NOTES_DIR } from './lib/repo.mjs'
import { branchView, commitGraph, trackingGap } from './lib/branches.mjs'
import { loadCandidates, refactorWindow } from './lib/refactor-window.mjs'
import { RANKED_GROUPS, rank, registerBlob, runFailure } from './lib/rank.mjs'
import { baselineNotes, baselineTree, symbolCandidates, symbolsPresent, vet } from './lib/vet.mjs'
import {
    formatBranch, formatCache, formatCoverage, formatDrift, formatFind, formatFlakes, formatRefactorWindow, formatSlowest,
    formatRank, formatStranded, formatTimeline, formatVet, formatWarnings,
} from './lib/views.mjs'
import {
    docsForBranch, docsSummary, docsUsage, forBranchSummary, forBranchUsage, headerSummary, headerUsage, indexDocs,
    indexSummary, indexUsage, listDocs, listSummary, listUsage, showCorpus, showDocument, showHeader, showSummary, showUsage,
} from './lib/docs-commands.mjs'
import { coverage, flakeCandidates, slowest, testTimeline } from './lib/codecov.mjs'
import {
    format, formatHeader, formatSection, formatTail,
    priorArt, summary as priorArtSummary, usage as priorArtUsage,
} from './lib/prior-art.mjs'

/**
 * The two flags every codecov subcommand takes, parsed in one place rather than three - and the
 * POSITIONALS with the flag values removed.
 *
 * `rest` is the part that matters. Finding the query with `args.find(a => !a.startsWith('--'))`
 * looks right and is wrong: `--branch` takes a VALUE, and a branch ref does not start with `--`
 * either, so `codecov test --branch <ref> <name>` took the REF as the search term and reported
 * "no test matching /<ref>/" - exit 0, plausible wording, wrong question answered. That is the
 * silent-wrong-answer shape bin/lib/codecov.mjs's header is written against, in the one command
 * whose whole value is being trusted during a bisect.
 */
export const cvOpts = (args) => {
    const branchAt = args.indexOf('--branch')
    // -1 IS A SENTINEL, NOT AN INDEX. Filtering on `i !== branchAt + 1` reads correctly and is
    // wrong when the flag is absent: indexOf returns -1, so branchAt + 1 is 0 and the filter drops
    // the FIRST POSITIONAL - the query itself. `codecov test <name>` then answered "give part of a
    // test name" and `codecov slow 3` silently printed 20 rows.
    const branchValueAt = branchAt >= 0 ? branchAt + 1 : -1
    const branch = branchAt >= 0 ? args[branchValueAt] : undefined

    // VALIDATE, BECAUSE EVERY BAD FORM HERE FAILS QUIETLY AND PLAUSIBLY. `--branch` with nothing
    // after it left branch undefined and silently queried EVERY branch; `--branch --fresh` took
    // the next flag as a branch name and returned a convincing empty result for a branch that
    // cannot exist; and an unknown flag was dropped by the startsWith('--') filter, so a typo ran
    // a different query than the one that was typed. None of those errored - they answered.
    const KNOWN = new Set(['--fresh', '--branch'])
    const unknown = args.filter((a) => a.startsWith('--') && !KNOWN.has(a))
    if (unknown.length) return { error: `unknown option(s): ${unknown.join(', ')} - known: --fresh, --branch <ref>` }
    // A REPEATED FLAG IS AMBIGUOUS, so it is refused rather than silently resolved. `--branch a
    // --branch b` took the FIRST and folded `b` into the positionals as a stray query term - the
    // same answer-a-different-question shape the guards above exist to stop, one level in.
    const repeated = [...KNOWN].filter((f) => args.filter((a) => a === f).length > 1)
    if (repeated.length) return { error: `${repeated.join(', ')} given more than once - which one did you mean?` }
    if (branchAt >= 0 && (branch === undefined || branch.startsWith('--'))) {
        return { error: '--branch needs a ref after it' }
    }

    return {
        fresh: args.includes('--fresh'),
        branch,
        rest: args.filter((a, i) => !a.startsWith('--') && i !== branchValueAt),
    }
}


/**
 * The notes area alone, for the two commands whose question is about in-flight NOTES. `corpusIndex`
 * now spans every docs area by default - the context query needs all three - and passing this keeps
 * `note find` and `stranded` answering exactly what they answered before the default widened.
 */
const NOTES_AREA = DOC_AREAS.filter((a) => a.dir === NOTES_DIR)

/**
 * The `docs` subcommands, held apart so the bare call can print their `when` lines without
 * restating them. Bodies and text in bin/lib/docs-commands.mjs; only the placement is here.
 * @type {Command[]}
 */
const DOCS_SUB = [
    {
        name: 'list',
        summary: listSummary,
        when: 'bare docs showed you a group and you want the documents in it, or you know the area and not the group',
        usage: listUsage,
        run: listDocs,
    },
    {
        name: 'show',
        summary: showSummary,
        when: 'a read-time header said other branches hold versions of this file, or you want the copy the baseline has rather than the one checked out',
        usage: showUsage,
        run: showDocument,
    },
    {
        name: 'header',
        summary: headerSummary,
        when: 'the read-time hook named this as its "more" command, or you have no hooks and want what they would have shown',
        usage: headerUsage,
        run: showHeader,
    },
    {
        name: 'index',
        summary: indexSummary,
        when: 'you want the whole list the session hook injects, refreshed, or are on a host without hooks and never saw it',
        usage: indexUsage,
        run: indexDocs,
    },
    {
        name: 'for-branch',
        summary: forBranchSummary,
        when: 'you start on a branch you did not cut, or want the notes and plans that already talk about the one you are on',
        usage: forBranchUsage,
        run: docsForBranch,
    },
]

/**
 * The registry.
 *
 * `when` is the sentence an agent needs to decide whether this is the tool - it answers "should I
 * reach for this now", which a name alone cannot.
 *
 * `run` takes the remaining argv and an `emit` for streaming, and returns `{ok, reason?, note?}`.
 * It never exits and never decides a code: a search that ran and found nothing is `ok: true`,
 * because "no hits" and "could not look" are different answers and this repo has been bitten by
 * conflating them. `note` is a sentence for whoever ran the command by hand - "nothing to look up",
 * the coverage of an empty result - that the front door prints to STDERR, so a hook capturing
 * stdout for injection gets the block or nothing; `reason` is what ok:false could not do.
 *
 * A command may instead carry `sub`, a nested registry. That is deliberately how the word "in-flight"
 * is disambiguated rather than by renaming the tool: `inflight note drift` is unmistakably about ONE
 * NOTE, while `inflight stranded` is a question about the whole directory. The product keeps its name
 * and the vocabulary does the work - Antony's call, and the right one, because the collision was only
 * ever between two senses of a word this repo already uses for both.
 *
 * @typedef {{name: string, summary: string, when: string, usage: string,
 *            sub?: Command[],
 *            run?: (args: string[], emit: (s: string) => void) => {ok: boolean, reason?: string, note?: string}}} Command
 * @type {Command[]}
 */
const COMMANDS = [
    {
        name: 'prior-art',
        summary: priorArtSummary,
        when: 'BEFORE forming any hypothesis, and before proposing anything that sounds new',
        usage: priorArtUsage,
        run: (args, emit) => {
            const byRef = args.includes('--by-ref')
            const headings = args.includes('--headings')
            const terms = args.filter((a) => a !== '--by-ref' && a !== '--headings')
            if (terms.length === 0) return { ok: false, reason: priorArtUsage }

            // Streamed per section in the default view, because a 438-ref search that prints nothing
            // until it finishes reads as a hang. --by-ref cannot stream: a cluster is a statement
            // about every section at once, so it has nothing to say until all of them are in.
            let streamed = false
            const result = priorArt(terms, byRef ? { headings } : {
                headings,
                onSection: (section, r) => {
                    if (!streamed) { emit(formatHeader(r)); streamed = true }
                    emit(formatSection(section, r))
                },
            })
            if (!result.ok) return { ok: false, reason: `prior-art: ${result.reason}` }
            if (byRef) emit(format(result, { byRef: true }))
            else emit(formatTail(result))
            return { ok: true }
        },
    },
    {
        name: 'note',
        summary: 'questions about ONE in-flight note, across every branch tip',
        when: 'you have a note or a feature name and need to know where it lives and how it varies',
        usage: `Usage: bin/inflight.mjs note <find|drift> [args...]`,
        sub: [
            {
                name: 'find',
                summary: 'which note is this, and which branches carry it',
                when: 'you know the feature but not the filename - including notes that never reached master',
                usage: `Usage: bin/inflight.mjs note find <fuzzy-name>

Substring match over every in-flight note path that exists on ANY ref, not just the checked-out one.
Measured 2026-09-01: 570 note paths exist across the refs and 165 are on origin/master, so the
working tree can show you under a third of them.

  bin/inflight.mjs note find 857
  bin/inflight.mjs note find quarantine`,
                run: (args, emit) => {
                    const query = args[0]
                    if (!query) return { ok: false, reason: 'note find: give a fuzzy name to match' }
                    const index = corpusIndex({ areas: NOTES_AREA })
                    if (!index.ok) return { ok: false, reason: `note find: ${index.reason}` }
                    emit(formatWarnings(freshnessWarnings(index.baseline, index.refs.length)))
                    emit(formatFind(findNotes(index, query), query, index))
                    return { ok: true }
                },
            },
            {
                name: 'drift',
                summary: 'how one note differs across every branch tip, and what each branch is',
                when: 'before editing a shared note, and when two branches may disagree about what is open',
                usage: `Usage: bin/inflight.mjs note drift [--all] <path>

Reports only what is DIVERGENT: versions carrying content the baseline has never held. A branch that
simply has not merged recently is not drift - it is behind, it gets further behind every time anyone
edits the note, and it is nobody's finding. For the fork's most-edited note that filter removes 198
of the 274 carrying refs.

Clusters by BLOB, so identical copies are one row and the diff runs once per distinct version rather
than once per ref. Each branch is named by facts only - its PR title, else the title of a note it
carries that the baseline does not, else the branch name. Nothing is summarised or inferred.

--all also lists the behind-only versions.

  bin/inflight.mjs note drift docs/inflight/bug-857-family.md`,
                run: (args, emit) => {
                    const all = args.includes('--all')
                    const path = args.find((a) => a !== '--all')
                    if (!path) return { ok: false, reason: 'note drift: give a note path (see: note find)' }
                    // No corpus index: this is a question about one path, so it asks git that.
                    const tips = refTips()
                    const base = baseline()
                    emit(formatWarnings(freshnessWarnings(base, tips.tips.length)))
                    const prs = prsByBranch()
                    if (!prs.ok) {
                        // gh being unavailable is not "these branches have no PR", and the drift
                        // output cannot say which it meant unless this line says it first.
                        emit(`  WARNING: ${prs.reason} - PR titles below are UNKNOWN, not absent.\n`)
                    }
                    // The refs and the baseline just resolved for the warning go in, so drift does
                    // not list them again; a failed listing goes in as absent, so drift reports it.
                    const d = drift(path, { prs: prs.map, all, tips: tips.ok ? tips.tips : null, base })
                    if (d.ok === false) return { ok: false, reason: `note drift: ${d.reason}` }
                    emit(formatDrift(d))
                    return { ok: true }
                },
            },
        ],
    },
    {
        name: 'docs',
        summary: docsSummary,
        when: 'you are about to act on anything under docs/inflight, docs/solutions or docs/plans, or want to see what the corpus holds',
        usage: docsUsage,
        sub: DOCS_SUB,
        // THE BARE CALL IS THE MAP (the plan's R13): the guide is built from the rows above so it
        // cannot say what help does not. `commands` are taken from the registry, not restated.
        run: (args, emit) => showCorpus(emit, DOCS_SUB.map((c) => ({ path: `docs ${c.name}`, summary: c.summary, when: c.when }))),
    },
    {
        name: 'branch',
        summary: 'what one branch IS - its PR, its session, what it integrates, and whether anything tracks it',
        when: 'you found a branch and do not know what it is, who owns it, or whether it is safe to delete',
        usage: `Usage: bin/inflight.mjs branch <ref>

Everything one branch is, in one place:

  PR and state; whether it is pushed anywhere at all; the Claude session that PRODUCED it (from the
  commit trailer, which travels with the branch) and separately who is HOLDING its worktree right now
  (from .worktree-owner, which is local and uncommitted); the notes it carries that the baseline has
  never had; and - from the commit graph, exactly - what it integrates and what integrates it.

RELATEDNESS IS CONTAINMENT, not a heuristic: a branch is a parent when this one already contains its
tip. One rev-list per ref builds the whole map, then every relationship is a set lookup.

It also answers whether ANYTHING tracks this branch - a PR, a mention in any note on the baseline
(by its bare name, so origin/x counts as named wherever x is), or a row in the branch registry
(branch_accounting in src/docs/development/upstream-map.yaml), printed with its class and note and
marked STALE when the branch has moved past the row's tip. When nothing does, it prints the remedy
rather than a finding, because a report gets skimmed and an instruction gets acted on. An
integration branch is not an orphan and is reported as what it is.

  bin/inflight.mjs branch origin/feats/ks-streams-reconciled`,
        run: (args, emit) => {
            const ref = args[0]
            if (!ref) return { ok: false, reason: 'branch: give a ref (e.g. origin/feats/ks-streams-reconciled)' }
            const graph = commitGraph()
            if (!graph.ok) return { ok: false, reason: `branch: ${graph.reason}` }
            emit(formatWarnings(freshnessWarnings(graph.baseline, graph.refs.length)))
            const prs = prsByBranch()
            if (!prs.ok) emit(`  WARNING: ${prs.reason} - PR state below is UNKNOWN, not absent.\n`)
            const view = branchView(graph, ref, prs.map)
            if (!view.ok) return { ok: false, reason: `branch: ${view.reason}` }
            emit(formatBranch(view, trackingGap(view)))
            return { ok: true }
        },
    },
    {
        name: 'cache',
        summary: 'what is cached, how old each kind is, and what policy decides that',
        when: 'you want to know whether an answer came from the network, or why a stale one persisted',
        usage: `Usage: bin/inflight.mjs cache            what is cached and how old
       bin/inflight.mjs cache clear     delete orphans (add --all for live caches too)

Only network answers are cached. Git data never is: git is already a cache, and a corpus cache that
lived here was deleted precisely because it hid a design mistake rather than paying for itself.

Each cache kind's freshness is stated once, in \`bin/lib/cache.mjs\`, and never by a caller. The
bulk PR listing is held for 24 hours; a per-branch answer for 6. The half that matters is that an
ABSENCE is not stored at all for the per-branch kind: "this branch has no PR" is the answer that
goes stale in the dangerous direction, so it is re-asked instead of remembered. That is what let a
hook whose whole job was to refresh this cache after \`gh pr create\` be deleted - it covered one
of the ways a PR appears and none of the others.

Freshness is stored inside each file, not in its name. A timestamped filename would show age in
\`ls\` and create a new file per write - the orphan accumulation that once left 7.4MB here in a
single session.`,
        sub: [
            {
                name: 'clear',
                summary: 'delete orphaned cache files, or everything with --all',
                when: 'an orphan is holding space, or you want the next run to go to the network',
                usage: `Usage: bin/inflight.mjs cache clear [--all]

Orphans only by default - a file no current code reads. Dropping a LIVE cache is a separate ask,
because the next run then pays full price, so it takes --all.`,
                run: (args, emit) => {
                    const r = cacheClear({ all: args.includes('--all') })
                    emit(r.removed.length === 0
                        ? '  nothing to clear'
                        : `  removed ${r.removed.length} file(s), ${Math.round(r.bytes / 1024)}K: ${r.removed.join(', ')}`)
                    return { ok: true }
                },
            },
        ],
        run: (args, emit) => {
            const known = knownCaches()
            emit(formatCache(cacheStatus(known), known))
            return { ok: true }
        },
    },
    {
        name: 'codecov',
        summary: 'coverage now; and per SUBCOMMAND, the recorded outcome and wall-clock of every test per commit',
        when: 'asking WHEN a test started failing, whether it is flaky, or what the coverage is now',
        usage: `Usage: bin/inflight.mjs codecov                    coverage totals, and per-flag
       bin/inflight.mjs codecov test <fuzzy>      one test's outcome per commit - the bisect
       bin/inflight.mjs codecov flaky             tests recorded with more than one outcome
       bin/inflight.mjs codecov slow [n]          slowest tests by last recorded wall-clock

Add --fresh to any of these to bypass the 10-minute cache, and --branch <ref> to scope to one branch.

NO TOKEN AND NO SETUP: this repo is public, so Codecov's API answers unauthenticated. It works from
a fresh sandbox and from CI, which is the whole reason it is reachable from here rather than being a
dashboard somebody has to remember to open.

WHAT IT IS FOR. Codecov keeps per-test outcome and duration per commit, for longer than a CI log is
retained. That answers "which commit did this start failing at" from RECORDED history rather than by
re-running builds, and it supplies the sighting evidence docs/quarantined-tests.md demands, which is
currently assembled by hand from logs that expire.

WHAT IT IS NOT FOR. \`duration_seconds\` is test wall-clock on a shared runner, not the library's
throughput. It must never feed the throughput regression comparison - see bin/lib/codecov.mjs.`,
        sub: [
            {
                name: 'test',
                summary: "one test's recorded outcome and duration, per commit, newest first",
                when: 'a test is failing and you need the commit it changed at, not a guess',
                usage: `Usage: bin/inflight.mjs codecov test <fuzzy-name> [--branch <ref>] [--fresh]

Substring match, case-insensitive, because you almost always hold the method name and not the
fully-qualified one. Several matches are listed rather than guessed at: resolving to the wrong test
here produces a confident answer to a question nobody asked.`,
                run: (args, emit) => {
                    const opts = cvOpts(args)
                    if (opts.error) return { ok: false, reason: `codecov test: ${opts.error}` }
                    const q = opts.rest[0]
                    if (!q) return { ok: false, reason: 'codecov test: give part of a test name' }
                    const r = testTimeline(q, opts)
                    if (!r.ok) return { ok: false, reason: `codecov test: ${r.reason}` }
                    emit(formatTimeline(r.value))
                    return { ok: true }
                },
            },
            {
                name: 'flaky',
                summary: 'tests recorded with more than one outcome - flake CANDIDATES, never a verdict',
                when: 'building the sighting evidence a quarantine entry needs, instead of re-reading CI logs',
                usage: `Usage: bin/inflight.mjs codecov flaky [--branch <ref>] [--fresh]

A candidate list. The same evidence fits a real regression that landed between two commits, which is
exactly why docs/quarantined-tests.md refuses to quarantine on a rate alone.`,
                run: (args, emit) => {
                    const opts = cvOpts(args)
                    if (opts.error) return { ok: false, reason: `codecov flaky: ${opts.error}` }
                    const r = flakeCandidates(opts)
                    if (!r.ok) return { ok: false, reason: `codecov flaky: ${r.reason}` }
                    emit(formatFlakes(r.value))
                    return { ok: true }
                },
            },
            {
                name: 'slow',
                summary: 'the slowest tests by their most recent recorded wall-clock',
                when: 'CI wall-clock is the complaint and you need to know which tests own it',
                usage: `Usage: bin/inflight.mjs codecov slow [n] [--branch <ref>] [--fresh]

Wall-clock on a shared GitHub runner. Good for "this test owns four minutes of every run"; not a
benchmark, and never an input to a throughput comparison.`,
                run: (args, emit) => {
                    const opts = cvOpts(args)
                    if (opts.error) return { ok: false, reason: `codecov slow: ${opts.error}` }
                    const n = opts.rest.find((a) => /^\d+$/.test(a))
                    const r = slowest(n ? Number(n) : 20, opts)
                    if (!r.ok) return { ok: false, reason: `codecov slow: ${r.reason}` }
                    emit(formatSlowest(r.value))
                    return { ok: true }
                },
            },
        ],
        run: (args, emit) => {
            const r = coverage()
            if (!r.ok) return { ok: false, reason: `codecov: ${r.reason}` }
            emit(formatCoverage(r.value))
            return { ok: true }
        },
    },
    {
        name: 'stranded',
        summary: 'notes that exist on a branch and have never reached master',
        when: 'looking for knowledge that will be lost if nobody acts - the stranded-work impact',
        usage: `Usage: bin/inflight.mjs stranded

A note absent from master is not automatically stranded. Three filters run, and the middle one was
expected to do most of the work and did almost none - stated because the wrong prediction is worth
more than the right conclusion:

  present on master now                          not stranded
  its blob lives on master under another path    a rename, proven exactly - removed 1 of 405
  master's HISTORY once had this path            it landed and was git rm'd - removed 40 more

What survives is clustered by ref-set, because one workstream's notes share their refs and listing
them separately buries the finding under its own volume.

SCOPE: docs/inflight/ only. The corpus index can read plans and solutions too; this command reports
the notes area alone, because the stranded-work impact is a contract docs/inflight/AGENTS.md makes
about notes. For the whole corpus - plans and solutions too - prior-art searches every area.`,
        run: (args, emit) => {
            const index = corpusIndex({ areas: NOTES_AREA })
            if (!index.ok) return { ok: false, reason: `stranded: ${index.reason}` }
            emit(formatWarnings(freshnessWarnings(index.baseline, index.refs.length)))
            emit(formatStranded(stranded(index), index))
            return { ok: true }
        },
    },
    {
        name: 'rank',
        summary: 'open notes across every ref by impact, and where that disagrees with the standing ranking',
        when: 'before re-ranking the backlog, or when deciding what to pick up next',
        usage: `Usage: bin/inflight.mjs rank                    the register delta, and the groups with open work
       bin/inflight.mjs rank --impact <group>   one group's rows, annotated

THE GATHER STEP IS NOT NEW AND THIS DOES NOT REBUILD IT. \`docs list inflight <impact>\` already reads
every ref, keeps open notes, groups them by impact and marks an off-baseline note with the branch it
was read from. What this adds is the carrying branch's pull request, the live-versus-archival split,
the number in the filename, an accounting of the open notes no impact bucket claimed, and the delta
against docs/inflight/process-candidate-ranking.md - which is the deliverable, because it turns the
next ranking pass from "read every note" into "look at these disagreements".

IT NEVER SAYS A BRANCH FIXES A NOTE. A note travels on the branch that produced it, so carriage is
cheap to know and ownership is not available at all - the worked case is a data-loss note carried by
one branch whose own text says the bug predates that branch's pull request. Rows say CARRIES.

The register is read from the baseline's blob, never your working tree, and is never written: its
value is the reasoning attached to the order, which no computed scheme carries.

  bin/inflight.mjs rank
  bin/inflight.mjs rank --impact data-loss`,
        run: (args, emit) => {
            const at = args.indexOf('--impact')
            const known = new Set(['--impact'])
            const unknown = args.filter((a) => a.startsWith('--') && !known.has(a))
            if (unknown.length) return { ok: false, reason: `rank: unknown option(s): ${unknown.join(', ')} - known: --impact <group>` }
            if (at >= 0 && (args[at + 1] === undefined || args[at + 1].startsWith('--'))) {
                return { ok: false, reason: 'rank: --impact needs a group after it' }
            }
            // A REPEATED FLAG IS AMBIGUOUS, refused rather than silently resolved - the same guard
            // `cvOpts` above makes for `--branch`, and for the same reason: taking the first and
            // dropping the rest answers a different question than the one that was typed.
            if (args.filter((a) => a === '--impact').length > 1) {
                return { ok: false, reason: 'rank: --impact given more than once - which one did you mean?' }
            }
            // AND THIS COMMAND TAKES NO POSITIONALS, so anything not consumed as the `--impact` value
            // is refused rather than dropped. Filtering on `startsWith('--')` alone let `rank stall`
            // and `rank --impact stall extra` run the UNSCOPED and the partially-scoped query
            // respectively - answering a different question than the one that was typed, with
            // nothing in the output to reveal it. Last of the three guards, so the more specific
            // messages above win when they apply.
            const stray = args.filter((a, i) => a !== '--impact' && !(at >= 0 && i === at + 1))
            if (stray.length) {
                return { ok: false, reason: `rank: takes no positional argument(s): ${stray.join(', ')} - did you mean --impact ${stray[0]}?` }
            }
            const group = at >= 0 ? args[at + 1] : null
            // AN UNKNOWN GROUP IS NOT AN ERROR, it is a question answered with the valid names -
            // the shape `docs list` already uses, so a typo prints the command that would have
            // worked rather than a usage wall.
            if (group !== null && !RANKED_GROUPS.includes(group)) {
                emit(`no group '${group}'. The groups that carry work to rank:\n`)
                for (const g of RANKED_GROUPS) emit(`  bin/inflight.mjs rank --impact ${g}`)
                return { ok: true }
            }
            const index = corpusIndex({ areas: NOTES_AREA })
            if (!index.ok) return { ok: false, reason: `rank: ${index.reason}` }
            emit(formatWarnings(freshnessWarnings(index.baseline, index.refs.length)))
            const prs = prsByBranch()
            // ONE `git log` for every note's first-added date - the age the rows are ordered by.
            const r = rank(index, { prs, register: registerBlob(index), ages: firstAddedDates(`${NOTES_DIR}/`), group })
            if (!r.ok) return { ok: false, reason: `rank: ${r.reason}` }
            emit(formatRank(r))
            // EVERYTHING THAT DID RUN IS ALREADY EMITTED, and only then does the run report that it
            // failed - the shape `refactor-window` uses for a candidate it could not measure. "The
            // delta was empty" and "the delta never ran" are different answers, and so are "no note
            // was dropped" and "a ref was never listed". `runFailure` owns which is which.
            const failed = runFailure(r)
            if (failed) return { ok: false, reason: `rank: ${failed}` }
            return { ok: true }
        },
    },
    {
        name: 'vet',
        summary: 'which open notes on the baseline to re-read first, and what about each looks stale before you open it',
        when: 'before a vetting sweep of docs/inflight, and before deciding what a release still gates on',
        usage: `Usage: bin/inflight.mjs vet                   every open note on the baseline, unvetted first
       bin/inflight.mjs vet --area <prefix>   one area - the filename prefix, e.g. ci, test, core, bug
       bin/inflight.mjs vet --all             deferred and closed notes too
       bin/inflight.mjs vet --ref <ref>       read that ref instead of the baseline - a sweep branch before it lands

The worklist for a vetting sweep. Every open note on the baseline, partitioned by whether it carries
an \`<!-- inflight-vetted: YYYY-MM-DD - what was checked -->\` marker, ordered by the index's group
order and then OLDEST FIRST by the date the note was first added on any ref - and annotated with the
cheap staleness signals: every fork number it cites is merged or closed, the number in its filename
is settled, a cited path or symbol no longer resolves on the baseline, a delete-when line.

A SIGNAL IS A REASON TO OPEN THE NOTE, NEVER A VERDICT. A note cites a merged pull request because
that is where the problem was found; a symbol is missing because the note proposes it. Nothing here
closes a note. docs/inflight/AGENTS.md -> "Vetting a note" names the five outcomes and the marker;
docs/grooming.md is the procedure for a whole sweep - follow it rather than re-deriving one.

Reads the baseline's blobs, never the working tree, and only the baseline: a note that exists only
on a branch is vetted by that branch's merge. \`rank\` is the every-ref view.

  bin/inflight.mjs vet
  bin/inflight.mjs vet --area bug`,
        run: (args, emit) => {
            const known = new Set(['--area', '--all', '--ref'])
            const unknown = args.filter((a) => a.startsWith('--') && !known.has(a))
            if (unknown.length) return { ok: false, reason: `vet: unknown option(s): ${unknown.join(', ')} - known: --area <prefix>, --all, --ref <ref>` }
            // THE SAME THREE GUARDS `rank` MAKES FOR `--impact`, for each valued flag: a missing
            // value, a repeated flag, and a positional that would otherwise be dropped silently.
            const valued = {}
            for (const flag of ['--area', '--ref']) {
                const at = args.indexOf(flag)
                if (at >= 0 && (args[at + 1] === undefined || args[at + 1].startsWith('--'))) {
                    return { ok: false, reason: `vet: ${flag} needs a value after it` }
                }
                if (args.filter((a) => a === flag).length > 1) {
                    return { ok: false, reason: `vet: ${flag} given more than once - which one did you mean?` }
                }
                valued[flag] = at >= 0 ? args[at + 1] : null
            }
            const consumed = new Set(Object.values(valued).filter((v) => v !== null))
            const stray = args.filter((a) => !known.has(a) && !consumed.has(a))
            if (stray.length) {
                return { ok: false, reason: `vet: takes no positional argument(s): ${stray.join(', ')} - did you mean --area ${stray[0]}?` }
            }
            const area = valued['--area'] !== null ? valued['--area'].replace(/-$/, '') : null
            const listed = baselineNotes({ ref: valued['--ref'] })
            if (!listed.ok) return { ok: false, reason: `vet: ${listed.reason}` }
            if (valued['--ref'] === null) emit(formatWarnings(freshnessWarnings(listed.baseline, 1, { invalidatingOnly: true })))
            const tree = baselineTree(listed.baseline)
            const symbols = symbolsPresent(listed.baseline, symbolCandidates(listed.notes))
            const v = vet(listed.notes, {
                numbers: numbersByValue(),
                tree,
                symbols,
                ages: firstAddedDates(`${NOTES_DIR}/`),
                area,
                all: args.includes('--all'),
                baseline: listed.baseline,
            })
            emit(formatVet(v))
            // THE SIGNALS THAT COULD NOT FIRE ARE A FAILED RUN, after everything that did run is
            // emitted - the rank shape. An unvetted list with no signals because gh was down reads
            // exactly like one where nothing is stale, and exit 2 is what tells them apart.
            if (!v.treeOk || !v.symbolsOk || !v.agesOk) return { ok: false, reason: 'vet: a git read failed - the answer above is incomplete' }
            if (!v.numbersOk) return { ok: false, reason: `vet: ${v.numbersReason} - the settled-number signals never ran` }
            return { ok: true }
        },
    },
    {
        name: 'refactor-window',
        summary: 'whether a file this repo means to decompose is cheap to decompose right now',
        when: 'before starting - or deferring - a refactor of a known oversized class, and to see what is blocking one',
        usage: `Usage: bin/inflight.mjs refactor-window [--if-open]
       bin/inflight.mjs refactor-window --hint-for <file>

docs/refactoring.md says its entries are to be picked up "when things are quiet". This evaluates
that, for the files listed in bin/refactor-candidates.json.

THE SIGNAL IS THE LARGEST SINGLE DIVERGENCE any live branch holds against the mainline - not the
number of branches touching the file. Measured 2026-09-02: PartitionState had dozens of live
branches with an open PR diverging from it and the largest of those was EIGHT LINES. A count calls
that blocked with nothing in its way.

The report names the branch and pull request holding that largest divergence, because the
alternative to waiting is to go and land it.

--if-open prints NOTHING when the signal ran and no candidate is open - the form the hooks use.
It still prints when anything FAILED, because a hook's silence is indistinguishable from a hook
that is broken.

Nothing is remembered between runs: no stored verdict, so it keeps saying so until the work is
done or the entry leaves the config. Thresholds are per candidate and live in that file; retuning
one is an ordinary commit.

--hint-for prints that file's one-line extraction hint and nothing else, reading only the config -
no git, no gh, no signal. It is what the edit-time hook calls in front of every edit, where the
full measurement would be unaffordable. Prints nothing for a file that is not a candidate.

  bin/inflight.mjs refactor-window
  bin/inflight.mjs refactor-window --if-open
  bin/inflight.mjs refactor-window --hint-for parallel-consumer-core/src/main/java/bz/stub/parallelconsumer/state/WorkManager.java`,
        run: (args, emit) => {
            // CONFIG ONLY, NO SIGNAL. This is what the edit-time hook calls, in front of every
            // single file edit, so it must not compute anything: the full signal is ~3.4s and forks
            // several hundred processes. Reading one small JSON file is ~35ms, and the hook's
            // alternative - parsing that JSON in bash - is the fragility this repo keeps a whole
            // gate to police. The loader stays the only thing that parses the file.
            const hintAt = args.indexOf('--hint-for')
            if (hintAt >= 0) {
                const target = args[hintAt + 1]
                if (!target) return { ok: false, reason: 'refactor-window --hint-for: give a file path' }
                const cfg = loadCandidates()
                if (!cfg.ok) return { ok: false, reason: `refactor-window: ${cfg.reason}` }
                // Suffix match, because a hook is handed an absolute path and the config is
                // repo-relative. Anchored on a separator so `.../OtherWorkManager.java` cannot
                // match `.../WorkManager.java`.
                const hit = cfg.candidates.find((c) => c.paths.some((p) => target === p || target.endsWith(`/${p}`)))
                if (hit) emit(`${hit.id}: ${hit.hint}`)
                return { ok: true }
            }

            const ifOpen = args.includes('--if-open')
            const r = refactorWindow()
            if (!r.ok) return { ok: false, reason: `refactor-window: ${r.reason}` }
            // SPLIT BY WHETHER THE WARNING INVALIDATES THE ANSWER, not by output mode. The first cut
            // suppressed all of them under --if-open, justified as skipping "a staleness NOTE" - but
            // `no-baseline` is not staleness, it is a declaration that the run is void, and it was
            // being dropped on exactly the path both hooks use. That put the compensating control
            // out of action in the one place the answer could be confidently wrong.
            const warnings = freshnessWarnings(r.baseline, r.liveRefs)
            // NEVER EMIT AN EMPTY STRING. `emit` is console.log, so `emit('')` writes a newline -
            // and the documented silent form then produces two bytes rather than none, which is
            // observable to any caller measuring stdout rather than using command substitution
            // (which strips trailing newlines and hid this from the self-test that asserted it).
            const warnText = formatWarnings(ifOpen ? warnings.filter((w) => INVALIDATING_WARNINGS.has(w.id)) : warnings)
            if (warnText) emit(warnText)
            const body = formatRefactorWindow(r, { ifOpen })
            if (body) emit(body)
            // A candidate that could not be measured is a failure of the RUN, not a quiet answer -
            // exit 2, so a caller can tell "nothing is open" from "this never looked".
            const failed = r.candidates.filter((c) => !c.ok)
            if (failed.length > 0) return { ok: false, reason: `refactor-window: ${failed.length} candidate(s) could not be measured` }
            return { ok: true }
        },
    },
]

/** Flatten one level, so help and lookup see `note find` as a first-class name. */
const flatten = (cmds, prefix = '') => cmds.flatMap((c) => (c.sub
    ? [{ ...c, path: `${prefix}${c.name}` }, ...flatten(c.sub, `${prefix}${c.name} `)]
    : [{ ...c, path: `${prefix}${c.name}` }]))

const ALL = flatten(COMMANDS)

/**
 * Every command path, `note drift` included.
 *
 * Exported so the self-test walks the registry instead of scraping this file with a regex. The
 * regex it replaced matched one indent level, so it saw the three top-level names and neither
 * subcommand - and two checks named "every registered command" quietly covered three fifths of them.
 */
export const COMMAND_PATHS = ALL.map((c) => c.path)

function help() {
    const width = Math.max(...ALL.map((c) => c.path.length))
    return [
        "bin/inflight.mjs - the front door for this repo's in-flight tooling.",
        '',
        'Usage: bin/inflight.mjs [--perf] <command> [args...]',
        '       bin/inflight.mjs help [<command>]',
        '',
        '--perf reports where the time went, to stderr: how many subprocesses of each kind, their',
        'total time, and the slowest single one. The cost here is almost always the COUNT rather',
        'than any one call - one `git ls-tree` is nothing, 436 of them is over a second.',
        '',
        'Commands:',
        ...ALL.flatMap((c) => [
            `  ${c.path.padEnd(width)}  ${c.summary}`,
            `  ${' '.repeat(width)}  when: ${c.when}`,
        ]),
        '',
        'Every command exits 0 when it RAN - whatever it found - and 2 when it could not run. An empty',
        'result and a search that never happened are different answers, and nothing here reports them alike.',
    ].join('\n')
}

/** Resolve argv to `{ok, output}`. Pure, so the self-test can drive it without a subprocess. */
function dispatch(argv, emit) {
    const [name, ...rest] = argv
    if (!name) return { ok: false, reason: help() }

    if (name === 'help' || name === '--help' || name === '-h') {
        if (!rest.length) return { ok: true, reason: help() }
        // Longest match first, so `help note drift` beats `help note`.
        const topic = [...ALL].sort((a, b) => b.path.length - a.path.length)
            .find((c) => rest.join(' ').startsWith(c.path))
        if (topic) return { ok: true, reason: topic.usage }
        return { ok: false, reason: `inflight: no such command '${rest.join(' ')}'\n\n${help()}` }
    }

    const top = COMMANDS.find((c) => c.name === name)
    if (!top) return { ok: false, reason: `inflight: no such command '${name}'\n\n${help()}` }
    if (!top.sub) return top.run(rest, emit)

    const child = top.sub.find((c) => c.name === rest[0])
    if (child) return child.run(rest.slice(1), emit)
    // A PARENT MAY ALSO BE A COMMAND. `cache` with no subcommand reports status; `note` alone does
    // not mean anything, so it has no `run` and still falls through to its usage. Without this a
    // parent's own run was unreachable, which is how `cache` printed its help instead of answering.
    if (!rest.length && top.run) return top.run(rest, emit)
    const which = rest[0] ? `'${name} ${rest[0]}'` : `'${name}' on its own`
    return { ok: false, reason: `inflight: no such command ${which}\n\n${top.usage}` }
}

/**
 * Was this file run, rather than imported?
 *
 * COMPARE REALPATHS, NEVER THE SPELLINGS. Node resolves `import.meta.url` through symlinks while
 * `process.argv[1]` is the path exactly as the caller typed it, so the two disagree whenever ANY
 * component of the path is a link - a symlinked checkout, a worktree behind one, a `/tmp` that is
 * one. On macOS `os.tmpdir()` is `/var/folders/...`, itself a link to `/private/var/folders/...`,
 * which is how this was found: bin/test-inflight.mjs builds every mutant under `mkdtempSync`, the
 * comparison was false in all of them, and the CLI body never executed. `inflight.mjs help` then
 * printed nothing and exited 0 whatever the mutation had done - so the one control asserting exit 0
 * failed, and every other invoke()-driven control was scored as "went red" without the mutation
 * having been exercised at all. Linux `/tmp` is not a link, so CI saw none of it.
 *
 * FAILS CLOSED. `argv[1]` need not name an existing file (`node --eval`, a deleted script), and
 * realpathSync throws on one that does not; deciding whether to run is not a thing to crash over,
 * so an unresolvable path means "not invoked directly".
 *
 * The guard itself has a negative control - `the-front-door-runs-through-a-symlinked-path` in
 * bin/test-inflight.mjs - which asserts exit 0 AND non-empty output, because exit 0 on its own is
 * exactly what the broken guard produced.
 */
function invokedDirectly() {
    if (!process.argv[1]) return false
    try {
        return realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url))
    } catch {
        return false
    }
}

// Guarded so this file can be imported for its registry without running a command. It remains the
// only file here permitted to exit the process; being importable is what lets the self-test assert
// on the registry rather than on a regex over the source.
if (invokedDirectly()) {
    const argv = process.argv.slice(2)
    // Stripped before dispatch, so no command has to know the flag exists.
    const perf = argv.includes('--perf')
    if (perf) perfStart()

    const { ok, reason, note } = dispatch(argv.filter((a) => a !== '--perf'), (s) => console.log(s))
    if (reason) (ok ? console.log : console.error)(reason)
    // A note is for the person at the terminal, never for the hook capturing stdout: the
    // session-start hook injected "master is on the baseline - nothing to look up" into every
    // session while `docs for-branch` said it on stdout.
    if (note) console.error(note)
    // stderr, so a caller piping stdout gets exactly what it would without the flag.
    if (perf) console.error(perfReport())
    process.exitCode = ok ? 0 : 2
}
