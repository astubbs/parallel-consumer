// Copyright (C) 2026 Antony Stubbs and contributors
//
// VIEWS. Reads what the query libraries return and produces strings; runs no git and decides no exit
// code. Kept apart from the queries so a caller that wants the findings - a hook building a session
// index, a gate deciding whether to fail - never pays to render them.
//
// `formatWarnings` is here rather than beside either caller because bin/lib/git.mjs's
// `freshnessWarnings` has two consumers and they rendered it identically, down to the eleven-space
// continuation indent and the one id that prints NOTE instead of WARNING. That was the second copy
// of a shared primitive appearing on the same branch that wrote the rule against it.
//
// THE DOCS FAMILY RENDERS IN bin/lib/docs-views.mjs - the divergence header, the injected-block
// frame, the corpus shape, the session index. It imports the three helpers below that both files
// need (`plural`, `formatWarnings`, `addedSizeText`); nothing here imports it back.

export const plural = (n, w) => `${n} ${w}${n === 1 ? '' : 's'}`

/**
 * WHAT WAS SEARCHED, in one sentence, for every command that answers across the refs.
 *
 * It lives here rather than beside either caller because it is the tool's core disclaimer - a
 * complete search of a stale corpus reads exactly like a complete search of a current one - and a
 * second copy of it would drift. `bin/lib/docs-views.mjs` owned it and `formatRank` restated it;
 * both now read the same sentence. Takes anything carrying `refs: {total, live, archival}` and
 * `baseline`, which is the shape `docsShape` and `rank` both return.
 */
export const refsText = (shape) => `${shape.refs.total} refs (${shape.refs.live} live, ${shape.refs.archival} archival); baseline ${shape.baseline}.`
export const scopeLine = (shape) => `searched ${refsText(shape)} Read from the refs, never the working tree.`

export function formatWarnings(warnings) {
    if (!warnings.length) return ''
    return `${warnings.map((w) => `  ${w.id === 'head-behind' ? 'NOTE' : 'WARNING'}: ${w.lines.join('\n           ')}`).join('\n')}\n`
}

/**
 * THE FOUR-WAY `added` CLASSIFICATION, WORDED ONCE PER PLACE IT APPEARS. `addedSinceMergeBase`
 * answers null (no merge-base to compare against), `{diffFailed}` (the diff command failed, which
 * is not "no change"), `{newFile}` (the branch created the file after diverging) or `{added,
 * removed}`; three renderers each carried their own ternary over those four cases, and a fifth
 * case added to the query would have been classified in one and fallen through the others. The
 * wording is a style row, so each caller's output is exactly what it was.
 */
const ADDED_SIZE_STYLES = {
    // `formatDrift`'s cluster label.
    drift: {
        none: 'differs (no merge-base version to compare against)',
        failed: 'size UNKNOWN - the diff command failed, which is not "no change"',
        created: 'added on this branch, after it diverged',
        delta: (a) => `+${a.added} -${a.removed} since its merge-base`,
    },
    // The parenthetical after the copy state in the divergence header: nothing when unknown.
    copy: {
        none: '',
        failed: ' (size unknown - the diff failed)',
        created: ' (created on this branch)',
        delta: (a) => ` (+${a.added} -${a.removed} since its merge-base)`,
    },
    // The padded size column of the header's largest-versions rows.
    header: {
        none: 'size unknown (no merge-base)',
        failed: 'size unknown (diff failed)',
        created: 'created after diverging',
        delta: (a) => `+${a.added} -${a.removed}`,
    },
}

/** @param {'drift'|'copy'|'header'} style which caller's wording to use */
export function addedSizeText(a, style) {
    const s = ADDED_SIZE_STYLES[style]
    if (!a) return s.none
    if (a.diffFailed) return s.failed
    if (a.newFile) return s.created
    return s.delta(a)
}

export function formatFind(hits, query, index) {
    if (hits.length === 0) {
        return `no in-flight note matching /${query}/ on any of ${plural(index.refs.length, 'ref')}.\n`
            + 'Nothing is a result here: this searched every branch tip, not the working tree.'
    }
    const out = [`${plural(hits.length, 'note')} matching /${query}/, across ${plural(index.refs.length, 'ref')}:\n`]
    for (const h of hits) {
        out.push(`  ${h.path}`)
        out.push(h.onBaseline
            ? `      on ${index.baseline}, ${plural(h.versionCount, 'version')} across ${plural(h.refCount, 'ref')}`
            : `      NOT ON ${index.baseline} - ${plural(h.versionCount, 'version')} across ${plural(h.refCount, 'ref')}`)
    }
    out.push('\nNext: bin/inflight.mjs note drift <path>')
    return out.join('\n')
}

export function formatDrift(d) {
    if (d.ok === false) return `prior-art: ${d.reason}`
    if (!d.found) return `no in-flight note at that path on any ref.\nTry: bin/inflight.mjs note find <fuzzy>`

    const cluster = (c, label) => {
        const out = [`  ${c.blob.slice(0, 9)}  ${plural(c.refs.length, 'ref')}  ${label}`]
        if (c.title) out.push(`      "${c.title}"`)
        for (const b of c.branches) {
            const pr = b.pr ? `  [astubbs/parallel-consumer#${b.pr.number} ${b.pr.state}]` : ''
            out.push(`      ${b.ref}${pr}`)
            if (b.themeFrom !== 'branch-name') out.push(`          ${b.theme}   (${b.themeFrom})`)
        }
        if (c.refs.length > c.branches.length) out.push(`      ... and ${c.refs.length - c.branches.length} more`)
        out.push('')
        return out.join('\n')
    }

    const out = [
        `${d.path}`,
        `  ${plural(d.refsCarrying, 'ref')} carry it, of ${d.refsTotal} searched; `
            + `${d.onBaseline ? `present on ${d.baseline}` : `ABSENT from ${d.baseline}`}\n`,
    ]

    if (d.divergent.length === 0) {
        out.push('  NOTHING DIVERGENT. Every other version is one this baseline has already held, so no')
        out.push('  branch is carrying content that would be lost.\n')
    } else {
        out.push(`  ${plural(d.divergent.length, 'version')} carry content ${d.baseline} has NEVER had `
            + `- on ${plural(d.divergent.reduce((n, c) => n + c.refs.length, 0), 'ref')}.`)
        out.push('  Sizes are against each branch\'s MERGE-BASE, so they say what the branch added, not how far')
        out.push(`  ${d.baseline} has moved since.\n`)
        for (const c of d.divergent) out.push(cluster(c, addedSizeText(c.added, 'drift')))
    }

    // A version held ONLY by a tag or a refs/backup ref was listed above as if it were a branch,
    // with a merge-base size and a "branch name" nobody can check out. It is preserved on purpose,
    // so it gets its own line - present, because the corpus looks everywhere, and labelled.
    if ((d.preserved ?? []).length > 0) {
        out.push(`  Preserved, not in flight: ${plural(d.preserved.length, 'version')} held only by archival refs `
            + `(${[...new Set(d.preserved.flatMap((p) => p.kinds))].join(', ')}):`)
        for (const p of d.preserved) out.push(`      ${p.blob.slice(0, 9)}  ${p.refs.join(', ')}`)
        out.push('')
    }
    if (d.behind.versions > 0) {
        out.push(`  Not shown: ${plural(d.behind.versions, 'version')} on ${plural(d.behind.refs, 'ref')} `
            + `that ${d.baseline} itself once held - those branches are simply behind, which is`)
        out.push('  not drift and gets worse on its own. Pass --all to see them.')
    }
    return out.join('\n')
}

export function formatStranded(clusters, index) {
    if (clusters.length === 0) return `nothing stranded: every note on every ref has reached ${index.baseline}.`
    const paths = clusters.reduce((n, c) => n + c.paths.length, 0)
    const out = [
        `${plural(paths, 'in-flight note')} exist on a branch and have NEVER reached ${index.baseline},`,
        `grouped into ${plural(clusters.length, 'cluster')} by the set of refs carrying them.`,
        '',
        'Filtered: notes on the baseline now; notes whose blob lives there under another name; and',
        "notes the baseline's history once had - those landed and were `git rm`d when their work closed.",
        '',
    ]
    const preserved = clusters.filter((c) => c.preserved).length
    if (preserved > 0) {
        out.push(`${preserved === 1 ? 'One cluster sits' : `${preserved} clusters sit`} ONLY in an archive - a tag or a \`refs/backup\` ref,`,
            'which is where this repository parks work before a re-cut. Preserved, not lost; marked below.', '')
    }
    for (const c of clusters) {
        // The example ref is a LIVE one where the cluster has any, because an archival ref name is
        // not somewhere a reader can go and continue the work.
        const eg = (c.liveRefs?.length ? c.liveRefs[0] : c.refs[0])
        out.push(`  ${plural(c.paths.length, 'note')} on ${plural(c.refCount, 'ref')} - e.g. ${eg}`
            + (c.preserved ? '   [ARCHIVE ONLY - preserved, not stranded]' : ''))
        for (const p of c.paths.slice(0, 5)) out.push(`      ${p}`)
        if (c.paths.length > 5) out.push(`      ... and ${c.paths.length - 5} more`)
        out.push('')
    }
    return out.join('\n')
}

export function formatBranch(v, gap) {
    if (!v.ok) return `${v.reason}\nTry: git for-each-ref --format='%(refname:short)'`

    const row = (k, val) => `  ${k.padEnd(12)}${val}`
    const out = [v.ref, '']

    out.push(row('PR', v.pr
        ? `astubbs/parallel-consumer#${v.pr.number} ${v.pr.state}  ${v.pr.title}`
        : 'none'))
    out.push(row('pushed', v.isRemote ? '(this IS the remote ref)'
        : v.upstream ? v.upstream
            : 'NOWHERE - this branch exists only on this disk'))
    // Two records, two questions - saying which is which is the point.
    out.push(row('session', v.session ? `${v.session}   (produced it; from a Claude-Session commit trailer)` : 'unknown'))
    if (v.holder) out.push(row('holding', `${v.holder}   (right now; from .worktree-owner, this machine only)`))
    out.push(row('commits', v.containedInBaseline
        ? `none the baseline lacks - fully contained in ${v.baseline}, safe to delete`
        : `${v.commitsOffBaseline} the baseline does not have`))
    out.push(row('notes', v.notesOnly.length === 0
        ? `none the baseline lacks`
        : `${v.notesOnly.length} that ${v.baseline} has never had`))
    for (const p of v.notesOnly.slice(0, 5)) out.push(`                  ${p}`)
    if (v.notesOnly.length > 5) out.push(`                  ... and ${v.notesOnly.length - 5} more`)

    // Each related branch shows its own PR, and says "no PR" rather than leaving a gap - absent and
    // unknown are different facts, and a blank column reads as neither.
    const rel = (r) => `                  ${r.ref.padEnd(52)} ${r.pr
        ? `astubbs/parallel-consumer#${r.pr.number} ${r.pr.state}`
        : 'no PR'}`
    if (v.parents.length) {
        out.push('', row('integrates', `${v.parents.length} branch(es) it fully contains`))
        for (const p of v.parents.slice(0, 10)) out.push(rel(p))
        if (v.parents.length > 10) out.push(`                  ... and ${v.parents.length - 10} more`)
    }
    if (v.children.length) {
        out.push('', row('absorbed by', `${v.children.length} branch(es) that contain it`))
        for (const c of v.children.slice(0, 10)) out.push(rel(c))
    }

    out.push('')
    if (v.mentions.length) out.push(row('tracked', `named in ${v.mentions.join(', ')}`))
    for (const e of v.explainedBy) {
        out.push(row('tracked', `astubbs/parallel-consumer#${e.pr.number} ${e.how}`))
    }
    const reg = v.registry
    if (reg.row) {
        const r = reg.row
        out.push(row('tracked', `by the branch registry, ${reg.path} on ${v.baseline}: `
            + [r.state && `state ${r.state}`, r.class && `class ${r.class}`].filter(Boolean).join(', ')))
        // Said BEFORE the note, because the note is what a reader acts on and this is why not to yet.
        if (reg.tipMatches === false) {
            out.push(row('STALE', `the row records tip ${r.tip}; the branch has moved since, so its note may `
                + 'describe different work - read the new commits before acting on it'))
        }
        if (r.note) out.push(`                  ${r.note}`)
    } else if (!reg.ok) {
        // Unknown is not absent: a gap below may be a registry row this could not read.
        out.push(row('registry', `UNREAD - ${reg.path} is on ${v.baseline} but could not be read`))
    }
    if (gap) {
        out.push(row('TRACKED', 'NOWHERE - no PR, no branch note, no registry row, named in no note on the baseline'))
        out.push(row('FIX', gap.remedy))
    } else if (!v.mentions.length && !v.explainedBy.length && v.pr) {
        out.push(row('tracked', `by its PR`))
    }
    return out.join('\n')
}

export function formatCache(status, known) {
    if (!status.exists) return `no cache directory yet at ${status.dir} - nothing has been cached.`
    const age = (ms) => (ms === null ? '-' : ms < 60000 ? `${Math.round(ms / 1000)}s`
        : ms < 3600000 ? `${Math.round(ms / 60000)}m` : `${Math.round(ms / 3600000)}h`)
    const size = (b) => (b < 1024 ? `${b}B` : b < 1048576 ? `${Math.round(b / 1024)}K` : `${(b / 1048576).toFixed(1)}M`)

    const out = [status.dir, '']
    const width = Math.max(...status.entries.map((e) => e.name.length), 12)
    for (const e of status.entries) {
        out.push(`  ${e.name.padEnd(width)}  ${size(e.bytes).padStart(7)}  ${age(e.ageMs).padStart(5)} old`
            + (e.orphan ? '   ORPHAN - nothing reads this any more' : ''))
    }
    const orphans = status.entries.filter((e) => e.orphan)
    out.push('')
    out.push(`  live: ${known.join(', ')}`)
    if (orphans.length) {
        out.push(`  ${orphans.length} orphan(s) holding ${size(orphans.reduce((t, e) => t + e.bytes, 0))}`
            + ` - clear with: bin/inflight.mjs cache clear`)
    }
    // Freshness is read from inside each file, because an mtime can be rewritten by anything that
    // touches it - and a cache that LOOKS fresh is worse than one that admits it is old.
    return out.join('\n')
}

/**
 * The refactor-window report.
 *
 * ONE SILENCE IS ALLOWED AND IT HAS TO BE EARNED. Under `--if-open` this returns the empty string
 * when the signal RAN and found no candidate open - and never when something failed. A hook's
 * correct silence is byte-identical to a broken hook, which `.claude/hooks/inject-branch-context.sh`
 * records as its own hard-won rule ("DEGRADED READS ARE LOUD, NEVER SHORT"), so every failure path
 * below prints. The caller turns a failed run into exit 2; this only decides what is worth saying.
 *
 * A FAILED CANDIDATE STILL LETS ITS PEERS REPORT. That is why the per-candidate `ok` exists, and
 * printing it inline rather than aborting is the whole point: one bad path must not produce the
 * silence that means "go ahead and refactor".
 */
export function formatRefactorWindow(r, { ifOpen = false } = {}) {
    const open = r.candidates.filter((c) => c.ok && c.open)
    const failed = r.candidates.filter((c) => !c.ok)
    if (ifOpen && open.length === 0 && failed.length === 0) return ''

    const out = []
    if (ifOpen) {
        out.push(`refactor-window: ${plural(open.length, 'candidate')} now cheap to decompose.`, '')
    } else {
        // `plural` appends a bare 's', so every noun here has to take one - "live branchs" shipped
        // in the first cut. `ref` is also the vocabulary the freshness warning above it already uses.
        out.push(`refactor-window: ${plural(r.candidates.length, 'candidate')}, `
            + `${plural(r.liveRefs, 'live ref')}, measured against ${r.baseline}.`, '')
    }
    const width = Math.max(...r.candidates.map((c) => c.id.length))

    // ORDERED BY DISTANCE TO OPEN, closest first, because the list answers two questions and config
    // order answered neither: which one can I start now, and which is furthest from ever being
    // startable. With four candidates the reader was left doing largest-over-threshold in their head
    // for each; with a dozen nobody would. An open candidate has a ratio at or below 1 and therefore
    // sorts to the top by construction. A candidate that could not be measured has no distance at
    // all and goes last rather than being given a fabricated position.
    const distance = (c) => (c.largest ? c.largest.churn / c.threshold : 0)
    const ordered = [...r.candidates].sort((a, b) => {
        if (a.ok !== b.ok) return a.ok ? -1 : 1
        return distance(a) - distance(b)
    })
    if (!r.prsKnown) {
        out.push(`  WARNING: ${r.prsReason} - pull requests below are UNKNOWN, not absent.`, '')
    }
    // BOTH ENDS, NAMED. The ordering already puts the nearest first, but the two questions actually
    // asked of this list - which can I start, and which is the worst - are answered by its ends, and
    // a reader should not have to infer that from position. Only when there is a spread to describe.
    const measured = ordered.filter((c) => c.ok)
    if (!ifOpen && measured.length > 1) {
        const near = measured[0]
        const far = measured[measured.length - 1]
        // A measured candidate always has `largest` here: one with none is `ok: false` and is
        // filtered out above, so this cannot dereference null while ranking.
        const say = (c) => (c.open ? `${c.id} (open now)`
            : `${c.id} (${(c.largest.churn / c.threshold).toFixed(1)}x over)`)
        out.push(`  nearest to workable: ${say(near)}`, `  furthest away:       ${say(far)}`, '')
    }

    for (const c of ordered) {
        if (ifOpen && c.ok && !c.open) continue
        if (!c.ok) {
            out.push(`  FAILED  ${c.id}`, `          ${c.reason}`, '')
            continue
        }
        const verdict = c.open ? 'OPEN' : 'BUSY'
        const size = c.largest ? `${c.largest.churn} touched` : 'no divergence'
        // The distance is the actionable half: "3.5x over" says how far off this one is, and
        // "180 to spare" says how much room an open one still has before it closes again.
        const gap = !c.largest ? 'no divergence at all'
            : c.open ? `${c.threshold - c.largest.churn} to spare`
                : `${(c.largest.churn / c.threshold).toFixed(1)}x over`
        out.push(`  ${verdict.padEnd(7)} ${c.id.padEnd(width)}   largest ${size}, threshold ${c.threshold} - ${gap}`)
        if (c.largest) {
            const pr = c.largest.pr ? `PR #${c.largest.pr.number} (${c.largest.pr.state})` : 'no pull request'
            // NAMED SO IT CAN BE ACTED ON. When the window is shut this is the branch to land in
            // order to open it, which is the operator's alternative to waiting.
            out.push(`          on ${c.largest.ref} - ${pr}`)
        }
        out.push(c.open
            ? '          go, or take this entry out of bin/refactor-candidates.json'
            : '          land that branch first, or wait')
        // IS THE PROBLEM GROWING while nobody takes the moment? Derived from git on every run rather
        // than recorded, so it cannot go stale the way docs/refactoring.md's own 1533 did.
        if (c.growth) {
            const g = c.growth
            const trend = g.delta === null ? 'did not exist then'
                : g.delta > 0 ? `up ${g.delta}`
                    : g.delta < 0 ? `DOWN ${-g.delta}`
                        : 'unchanged'
            out.push(`          ${g.now} lines, ${trend} over the last ${g.days} days`)
        }
        // R15. A superset - it also counts branches predating the file - and worth printing anyway,
        // because a path the config was never told about is otherwise indistinguishable from quiet.
        // COUNT LAST, so neither line has a verb to agree with. `plural` inflects the noun and not
        // the verb, so "N live refs carry it" reads "1 live ref carry it" at the boundary - which
        // these two lines reach routinely, one of them on this repository today.
        if (c.unmatchedRefs > 0) {
            out.push(`          live refs carrying it under none of its `
                + `${plural(c.paths.length, 'configured path')}: ${c.unmatchedRefs}`)
        }
        // A ref that carries the file but could not be measured - no merge-base with the baseline is
        // the usual cause. It is neither a divergence nor an absence, and printing it is the only
        // thing standing between "we looked and found nothing" and "we could not look at this bit".
        if (c.unanswerableRefs > 0) {
            out.push('          live refs carrying it that could not be measured '
                + `(no merge-base with the baseline?): ${c.unanswerableRefs}`)
        }
        out.push('')
    }
    return out.join('\n')
}
// --- Codecov. What the recorded test history looks like when a human reads it. -------------------
//
// Every one of these renders the CACHED marker and the TRUNCATED marker when they apply. That is not
// decoration: a stale answer and a bounded answer are both answers a reader would act on differently,
// and bin/lib/codecov.mjs's header explains why a silently-capped list is the failure mode worth
// spending two lines on.

// `2026-09-02 03:24` - minutes, in UTC as the API returns it. The date is here because ordering
// should be readable off the line itself: a reader holding two shas otherwise has to go and look up
// which came first, which is exactly the cross-reference this whole command exists to remove.
const stamp = (iso) => (iso ? String(iso).replace('T', ' ').slice(0, 16) : '                ')

const cacheNote = (v) => (v.cached ? '  (cached - add --fresh to refetch)' : '')
const truncNote = (v) => (v.truncated
    ? '\n\nWARNING: hit the page bound - this is NOT the whole history, so an absence here proves nothing.'
    : '')

export function formatCoverage(v) {
    const t = v.totals
    const out = [`coverage ${t.coverage}% - ${t.hits}/${t.lines} lines across ${plural(t.files ?? 0, 'file')}`]
    if (t.misses !== undefined) out.push(`  ${t.misses} missed, ${t.partials} partial, ${t.branches} branches`)
    if (v.flagsFailed) {
        out.push(`\nPER-FLAG COVERAGE UNAVAILABLE: ${v.flagsFailed}`)
        out.push('That is a failed request, NOT a repository with no flags - the two used to print alike.')
    }
    if (v.flags.length) {
        out.push('\nper flag, ON THE DEFAULT BRANCH:')
        for (const f of v.flags) out.push(`  ${f.flag_name.padEnd(26)} ${Math.round((f.coverage ?? 0) * 100) / 100}%`)
        out.push('\nA flag at 0% here is expected, not a broken upload: only the push-only `build` job')
        out.push('runs on master, and it carries `default`. The per-suite flags are pull_request-only.')
    }
    return out.join('\n')
}

export function formatTimeline(v) {
    if (v.matches.length === 0) {
        return `no test matching /${v.query}/ in ${plural(v.corpus, 'recorded test')}.\n`
            + 'Nothing is a result, but a WEAK one: Codecov only knows tests whose suite has uploaded\n'
            + 'results since that upload was turned on. A test that never ran here has no history.'
    }
    if (v.matches.length > 6) {
        const out = [`${plural(v.matches.length, 'test')} match /${v.query}/ - too many to be one question. Narrow it:\n`]
        for (const m of v.matches.slice(0, 25)) out.push(`  ${m.name}`)
        if (v.matches.length > 25) out.push(`  ... and ${v.matches.length - 25} more`)
        return out.join('\n')
    }
    const out = []
    for (const m of v.matches) {
        out.push(`${m.name}${cacheNote(v)}`)
        for (const o of m.observations) {
            const secs = typeof o.seconds === 'number' ? `${o.seconds.toFixed(1)}s`.padStart(8) : '       -'
            const mark = o.outcome === 'pass' ? ' ' : '!'
            out.push(`  ${mark} ${String(o.outcome).padEnd(8)} ${secs}  ${stamp(o.at)}  ${o.sha}  ${o.branch ?? ''}`)
            if (o.failure) out.push(`      ${String(o.failure).split('\n')[0].slice(0, 100)}`)
        }
        const outcomes = new Set(m.observations.map((o) => o.outcome))
        out.push(outcomes.size > 1
            ? '  -> outcome CHANGED across these commits. Which commit it changed AT is above;'
            + '\n     whether that is a flake or a regression is not something this can tell you.'
            : `  -> ${plural(m.observations.length, 'run')}, all ${[...outcomes][0]}.`)
        out.push('')
    }
    return out.join('\n').trimEnd() + truncNote(v)
}

export function formatFlakes(v) {
    if (v.candidates.length === 0) {
        // truncNote ON THE NEGATIVE PATH TOO. It was only appended to the non-empty return, so a
        // walk that hit the page bound and happened to find no varying outcome printed a clean
        // negative with no hint that older history was never read - the one result someone might
        // act on by REMOVING a quarantine.
        return `no test has been recorded with more than one outcome.${cacheNote(v)}\n`
            + 'That is not "no flakes": it is no flake VISIBLE in the uploaded history, which starts\n'
            + 'when the test-results upload was turned on and covers only suites that upload.'
            + truncNote(v)
    }
    const out = [`${plural(v.candidates.length, 'test')} recorded with more than one outcome:${cacheNote(v)}\n`]
    for (const c of v.candidates) {
        out.push(`  ${c.name}`)
        const span = [c.observations[c.observations.length - 1], c.observations[0]].map((o) => stamp(o.at))
        // THREE MARKERS, NOT TWO, and the BRANCH beside each. A skip rendered as `X` was
        // indistinguishable from a failure, so the line showed more markers than the run count it
        // sat under and overstated the evidence. And the default query spans every branch, so
        // printing only outcome+sha made one master pass plus one PR-branch failure look exactly
        // like a master-state flake - which is the distinction docs/quarantined-tests.md turns on.
        const mark = (o) => (o.outcome === 'pass' ? '.' : o.outcome === 'skip' ? 's' : 'X')
        out.push(`      ${c.failures} non-pass of ${plural(c.runs, 'run')}, ${span[0]} to ${span[1]}`
            + `\n      ${c.observations.map((o) => `${mark(o)}${o.sha}@${o.branch ?? '?'}`).join(' ')}`
            + '\n      . pass · X non-pass · s skipped (skips are excluded from the run count above)')
    }
    out.push('\nCANDIDATES, not a verdict. The same evidence fits a real regression, which is why')
    out.push('docs/quarantined-tests.md will not quarantine on a rate. Next: inflight codecov test <name>')
    return out.join('\n') + truncNote(v)
}

export function formatSlowest(v) {
    const out = [`slowest of ${plural(v.tests, 'recorded test')}`
        + ` (${Math.round(v.totalSeconds)}s total):${cacheNote(v)}\n`]
    for (const r of v.rows) {
        out.push(`  ${`${r.seconds.toFixed(1)}s`.padStart(8)}  ${r.name}`
            + (r.flags.length ? `  [${r.flags.join(',')}]` : ''))
    }
    out.push('\nWall-clock on a shared runner, NOT a benchmark - see bin/lib/codecov.mjs. Never feed')
    out.push('this to a throughput comparison; that is what bin/check-throughput-regression.mjs is for.')
    return out.join('\n') + truncNote(v)
}

/**
 * The backlog view: groups of open notes, and the register delta.
 *
 * THE DELTA IS FIRST because it is the deliverable - the ranking pass wants the disagreements, not
 * the corpus. The groups follow as a map with the command that scopes to each, which is the
 * interface every level of this front door already uses.
 *
 * ASYMMETRIC ON PURPOSE. What the register ranks is a handful of entries, so each is listed with the
 * reason it needs attention. What it does not name is nearly every open note in the repository, so
 * that half is a count per group until a group scopes the call - listing it unscoped would be the
 * whole-corpus dump this command exists to avoid, arriving under the name "delta".
 */
export function formatRank(r) {
    const out = []
    const cmd = (g) => `bin/inflight.mjs rank --impact ${g}`

    if (r.unreadableRefs.length > 0) {
        out.push(`  COULD NOT LIST the notes on ${plural(r.unreadableRefs.length, 'ref')}, so this answer does not cover them:`)
        out.push(`      ${r.unreadableRefs.slice(0, 5).join(', ')}${r.unreadableRefs.length > 5 ? ', ...' : ''}`)
        out.push('')
    }
    if (r.unreadable.length > 0) {
        // EVERY LISTED VERSION, because a path with one version missing and one read still appears
        // below as a row - built from what did read, and named here as incompletely read.
        out.push(`  COULD NOT READ every listed version of ${plural(r.unreadable.length, 'note')} - this answer is INCOMPLETE:`)
        for (const p of r.unreadable) out.push(`      ${p}`)
        out.push('')
    }
    if (!r.prsOk) {
        out.push(`  WARNING: ${r.prsReason} - pull-request state below is UNKNOWN, not absent.\n`)
    }

    const d = r.delta
    if (!d.ok) {
        out.push(`  THE DELTA DID NOT RUN: ${d.reason}`)
        out.push('  Everything below is the grouping alone - not a statement that the register agrees with it.\n')
    } else {
        out.push(`the register (${'docs/inflight/process-candidate-ranking.md'}) against the corpus:\n`)
        if (d.recognised === 0) {
            // ZERO RECOGNISED ENTRIES IS NOT AGREEMENT. The parse reads list items citing a note
            // filename or an `astubbs#<n>`; a register saying neither is out of its reach, and
            // saying nothing here would render that as a register everything agrees with.
            out.push('  the register was READ but the parse recognised no entry in it - so the delta below')
            out.push('  is not a finding about the register, it is the parse not reaching it.')
        } else if (d.stale.length === 0) {
            out.push(`  ${coverage(d)}; nothing it recognises has stopped being open work.`)
        } else {
            out.push(`  ${coverage(d)}. Ranked, but no longer open work in an impact bucket:`)
            for (const e of d.stale) out.push(`      ${e.cites.join(' / ').padEnd(52)}${e.reason}`)
        }
        if (d.unrankedCounts.length > 0) {
            // "NOT NAMED BY THE REGISTER" IS A CLAIM THE PARSE CANNOT MAKE WHEN IT DID NOT READ THE
            // WHOLE REGISTER. The same numerator-without-a-denominator defect `coverage` fixed for
            // the recognised count, on the other half: a note named by one of the list items this
            // parse does not reach was counted here as unranked, three lines under a sentence saying
            // those items are outside the delta entirely. The counts stay - withholding them would
            // lose the view - but they say which question they answer.
            out.push('', d.items > d.recognised
                ? '  open and not named by any entry this parse RECOGNISED - the unread items above may'
                    + '\n  name some of these, so this is an upper bound:'
                : '  open and NOT named by the register:')
            for (const u of d.unrankedCounts) {
                out.push(r.scoped === null
                    ? `      ${u.key.padEnd(18)}${String(u.count).padStart(4)}    ${cmd(u.key)}`
                    : `      ${plural(u.count, 'note')} in ${u.key}`)
            }
        }
        out.push('')
    }

    for (const g of r.groups) {
        out.push(`  ${g.label}`)
        // Rows only when a group scopes the call - the bare call is the map, never the dump.
        if (r.scoped === null) { out.push(`      ${plural(g.rows.length, 'open note')}    ${cmd(g.key)}`); continue }
        for (const row of g.rows) {
            out.push(`      ${row.name}`)
            if (row.title) out.push(`          "${row.title}"`)
            // The ordering key, on the row, so a reader can see WHY this row is above the next one.
            out.push(`          first added ${row.age ?? 'on an unknown date - sorted after every dated row'}`)
            out.push(`          ${carriage(row, r)}`)
            // Which side of the delta this row is on, on the row - not only as a count above.
            if (row.ranked) out.push('          the register already names this one')
            if (row.number) {
                const which = { fork: 'this fork', upstream: 'confluentinc', unknown: 'NOT attributable from the filename - try both' }
                out.push(`          number in the filename: ${row.number.value} (${which[row.number.attribution]})`)
                for (const c of row.number.commands) out.push(`              ${c}`)
            }
            // NOT `d` - that is the delta, thirty lines up in this same function.
            for (const dis of row.disagreement) {
                // NAMING AN ARCHIVE AS IF IT WERE A BRANCH sends a reader to check out a tag. The
                // rule is three lines up in this file's own carriage sentence; the line printing it
                // did not follow it.
                const where = dis.archival ? `${dis.ref} (an ARCHIVE)` : dis.ref
                out.push(`          DISAGREEMENT: on ${where} this note reads as ${dis.group}, not ${row.group}`)
            }
            // EVERY LEVEL PRINTS THE NEXT LEVEL'S COMMAND - the front door's whole interface, and
            // what `docs list inflight <impact>` already does for the same rows. Without it a reader
            // who wants the note has to know `docs show` exists and retype the path.
            out.push(`          bin/inflight.mjs docs show ${row.path}`)
        }
        out.push('')
    }

    if (r.groups.length === 0) {
        // AN EMPTY RESULT IS AN ANSWER AND HAS TO LOOK LIKE ONE. Saying nothing here is
        // indistinguishable from a section that was dropped, which is the silence this whole
        // command is organised against.
        out.push(r.scoped === null
            ? '  no open note is in any impact bucket.'
            : `  no open note is in ${r.scoped}. That is a result: nothing on any ref carries one.`)
    }

    if (r.excluded.length > 0) {
        // ACROSS THE WHOLE CORPUS, and it says so - these counts are identical scoped or not, so
        // sitting them unqualified among scope-limited lines read as if they described the group.
        out.push(`  not work waiting to be ranked, across the whole corpus: `
            + `${r.excluded.map((e) => `${e.count} ${e.key}`).join(', ')}`)
    }
    out.push(`\n  ${scopeLine(r)}`)
    // SAID ONCE PER RUN, NOT ONCE PER ROW. A row read off the baseline carries a pull-request suffix
    // when one exists and `[PR state UNKNOWN]` when the lookup could not answer - so the remaining
    // case, no suffix at all, is the one a reader cannot tell apart from nobody having asked. Codex
    // asked for an explicit per-row absence marker (astubbs/parallel-consumer#438); it was declined
    // because most carrying refs have no pull request, so that marker would land on the majority of
    // rows and crowd out the informative suffix on the minority that carry one. Stating it here
    // removes the ambiguity at no per-row cost. Operator ruling, 2026-09-06.
    out.push('  A row with no pull-request suffix means the lookup answered and found none; a lookup')
    out.push('  that could not answer prints [PR state UNKNOWN] instead.')
    out.push('  An empty group means nothing on any ref carries one, not that your checkout has none.')
    return out.join('\n')
}

/**
 * How much of the register the parse actually reached, never a bare numerator.
 *
 * "11 entries recognised" reads as a complete reading of the register and is not: the ready-picks
 * half cites bare `#40` and `confluentinc#...` numbers this parse does not reach. Saying the
 * denominator, and what the unreached items look like, is the difference between a coverage
 * statement and a claim. (It also stops `plural` making "entrys", which it did.)
 */
function coverage(d) {
    const entries = d.recognised === 1 ? '1 entry' : `${d.recognised} entries`
    const outside = d.items - d.recognised
    return `${entries} of ${d.items} list items recognised`
        + (outside > 0
            ? ` - the other ${outside} cite something this parse does not read (a bare number, or an upstream one), so they are outside the delta entirely`
            : '')
}

/**
 * The one sentence that must never read as ownership.
 *
 * On the baseline, carriage is evidence of nothing - every branch cut from it carries the note. Off
 * it, the carrying branch is the most useful thing in the row, and its pull request is named as a
 * fact about the BRANCH rather than about the note's subject.
 */
function carriage(row, r) {
    // THE REF ACTUALLY READ, not the path's on-baseline fact. A note deferred on the baseline and
    // open on a branch is read from that branch, and the every-branch-carries-it sentence would be a
    // lie about the row whose whole point is that branch.
    if (row.readFromBaseline) return `on ${r.baseline} - every branch cut from it carries this, so carriage names no owner`
    // EVERY OFF-BASELINE READ GETS THE PULL-REQUEST SUFFIX, because the ref is the point of the row.
    // This one returned before reaching it, so a note deferred on the baseline and open on a branch
    // with an open pull request rendered with no pull request at all - the row where naming it
    // matters most, since the branch is the only place the work is live.
    const pr = row.pr ? `  [astubbs/parallel-consumer#${row.pr.number} ${row.pr.state}]` : (row.prKnown ? '' : '  [PR state UNKNOWN]')
    if (row.onBaseline) {
        return `read from ${row.readRef}, NOT ${r.baseline} - the baseline's copy is not open work, this ref's is${pr}`
            + ` - CARRIES the note, which is not the same as fixing what it describes`
    }
    const where = row.preserved
        ? `preserved only on ${row.readRef} - an archive, so nothing here will land it`
        // READ FROM AN ARCHIVE WHILE SOMETHING LIVE CARRIES IT: every live copy is closed and the
        // open one survives on a tag. Naming the tag without saying it is one reads as a branch
        // somebody could go and work on.
        : `carried by ${plural(row.carryingRefs.length, 'ref')}, read from ${row.readRef}`
            + `${row.readRefArchival ? ' (an ARCHIVE - the live copies are closed)' : ''}${pr}`
    return `${where} - CARRIES the note, which is not the same as fixing what it describes`
}

/**
 * The vetting worklist: unvetted notes first, in the order the sweep should read them, each with
 * the cheap signals that fired; the vetted ones as a dated list underneath.
 *
 * A SIGNAL PRINTS AS A REASON TO LOOK, in words, never as a score - the header of bin/lib/vet.mjs
 * says why. The counts come first so a reader knows the size of the job before the rows.
 */
export function formatVet(v) {
    const out = []
    const scope = v.area ? ` in the \`${v.area}-\` area` : ''
    out.push(`vetting worklist for the open notes on ${v.baseline}${scope}${v.all ? ', deferred and closed included' : ''}:\n`)
    out.push(`  ${plural(v.total, 'note')}: ${v.unvetted} never vetted, ${v.vetted} carrying an inflight-vetted marker,`
        + ` ${v.withSignals} with at least one staleness signal`)
    if (v.excluded.length > 0) {
        out.push(`  not in this list: ${v.excluded.map((e) => `${e.count} ${e.key}`).join(', ')} - bin/inflight.mjs vet --all includes them`)
    }
    if (!v.numbersOk) out.push(`  WARNING: ${v.numbersReason} - the settled-number signals could not fire, so their absence below means nothing`)
    if (!v.treeOk) out.push('  WARNING: the baseline tree could not be listed - the cited-path signal could not fire')
    if (!v.symbolsOk) out.push('  WARNING: the source grep did not run - the cited-symbol signal could not fire')
    if (!v.agesOk) out.push('  WARNING: the first-added dates could not be read - rows are in path order within a group, not by age')
    out.push('')
    out.push('  Order: the index\'s group order (registers, then the impact scale), then OLDEST FIRST by the date')
    out.push('  the note was first added on any ref. A signal is a reason to open the note, never a verdict;')
    out.push('  docs/inflight/AGENTS.md -> "Vetting a note" names the five outcomes; docs/grooming.md is the sweep.')
    out.push('')

    const vettedRows = []
    for (const g of v.groups) {
        const unvetted = g.rows.filter((r) => !r.vetted)
        for (const r of g.rows) if (r.vetted) vettedRows.push(r)
        if (unvetted.length === 0) continue
        out.push(`  ${g.label}`)
        for (const row of unvetted) {
            out.push(`      ${row.name}`)
            if (row.title) out.push(`          "${row.title}"`)
            out.push(`          first added ${row.age ?? 'on an unknown date'}${row.type ? `, ${row.type}` : ''}`)
            for (const s of row.signals) out.push(`          ${s.key}: ${s.detail}`)
            out.push(`          bin/inflight.mjs docs show ${row.path}`)
        }
        out.push('')
    }
    if (v.unvetted === 0) out.push(v.total === 0 ? '  no open note is in scope. That is a result: nothing on the baseline matches.' : '  every note in scope carries a vetted marker.', '')

    if (vettedRows.length > 0) {
        out.push('  already vetted - the date is when, the rest is what was checked:')
        vettedRows.sort((a, b) => a.vetted.date.localeCompare(b.vetted.date) || a.path.localeCompare(b.path))
        for (const r of vettedRows) {
            out.push(`      ${r.vetted.date}  ${r.name.padEnd(64)} ${r.vetted.what}`)
            for (const s of r.signals) out.push(`          still fires: ${s.key} - ${s.detail}`)
        }
        out.push('')
    }
    out.push(`  Read from ${v.baseline}, never the working tree. Ages are first-added dates across every ref.`)
    return out.join('\n')
}
