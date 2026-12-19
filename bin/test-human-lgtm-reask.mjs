#!/usr/bin/env node
// Copyright (C) 2026 Antony Stubbs and contributors
//
// Self-test for the re-run step in .github/workflows/human-lgtm-reask.yml.
//
// That step holds `actions: write`, so it checks nothing out and calls no script from the tree - which
// means there is no script file to test. This test runs the step's own `run:` block instead, cut out
// of the workflow by its step name, under the same shell flags GitHub uses, against a stub `gh` that
// answers from fixtures and records every call. So what is pinned is the code that ships, not a copy.
//
// What it pins: the re-run goes to the NEWEST `pull_request` run naming THIS PR (not another PR on the
// same head, not an older run); a run still in progress is waited for, then re-run, never re-run
// early; a fork head, a missing run, a run that never finishes and a refused re-run all fail the job
// without re-running anything. It never reaches the network.

import { spawnSync } from 'node:child_process'
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const HERE = dirname(fileURLToPath(import.meta.url))
const WORKFLOW = join(HERE, '..', '.github', 'workflows', 'human-lgtm-reask.yml')
const STEP_NAME = 'Re-run the human LGTM gate so it reads this review'
const REPO = 'astubbs/parallel-consumer'
const PR = '558'
const HEAD = 'abc123'

let failures = 0
const check = (desc, ok, detail = '') => {
    if (ok) console.log(`ok    ${desc}`)
    else { console.error(`FAIL  ${desc}${detail ? `\n        ${detail}` : ''}`); failures++ }
}

// Cut the step's `run: |` block out of the workflow by indentation. Fails loudly if the step was
// renamed, rather than testing nothing.
const extractRunBlock = (yaml, stepName) => {
    const lines = yaml.split('\n')
    const at = lines.findIndex(l => l.trim() === `- name: ${stepName}`)
    if (at < 0) throw new Error(`step "${stepName}" not found in ${WORKFLOW}`)
    const runAt = lines.findIndex((l, i) => i > at && /^\s*run: \|\s*$/.test(l))
    if (runAt < 0) throw new Error(`step "${stepName}" has no 'run: |' block`)
    const runIndent = lines[runAt].search(/\S/)
    const body = []
    for (const l of lines.slice(runAt + 1)) {
        if (l.trim() !== '' && l.search(/\S/) <= runIndent) break
        body.push(l)
    }
    const indent = Math.min(...body.filter(l => l.trim()).map(l => l.search(/\S/)))
    return body.map(l => l.slice(indent)).join('\n')
}

const script = extractRunBlock(readFileSync(WORKFLOW, 'utf8'), STEP_NAME)

// The stub answers `gh api <path>` from the scenario and records every call. A route's answers are
// consumed in order, the last one repeating, so a run can be in progress and then complete.
const STUB = `#!/usr/bin/env node
const fs = require('fs')
const sc = JSON.parse(fs.readFileSync(process.env.GH_STUB, 'utf8'))
const args = process.argv.slice(2)
const post = args.includes('-X') && args[args.indexOf('-X') + 1] === 'POST'
const path = args[args.length - 1]
fs.appendFileSync(process.env.GH_STUB_LOG, (post ? 'POST ' : 'GET ') + path + '\\n')
if (post) process.exit(sc.postExit || 0)
const key = path.includes('/actions/workflows/') ? 'runs' : 'pull'
const counts = fs.existsSync(process.env.GH_STUB_STATE) ? JSON.parse(fs.readFileSync(process.env.GH_STUB_STATE, 'utf8')) : {}
const n = counts[key] || 0
counts[key] = n + 1
fs.writeFileSync(process.env.GH_STUB_STATE, JSON.stringify(counts))
const answers = sc[key]
process.stdout.write(JSON.stringify(answers[Math.min(n, answers.length - 1)]))
`

const pull = (headRepo = REPO) => ({ head: { sha: HEAD, repo: headRepo ? { full_name: headRepo } : null } })
const run = (id, runNumber, status, prs = [Number(PR)]) =>
    ({ id, run_number: runNumber, status, pull_requests: prs.map(number => ({ number })) })
const runs = (...workflowRuns) => ({ workflow_runs: workflowRuns })

const scenario = (desc, sc, expect) => {
    const dir = mkdtempSync(join(tmpdir(), 'reask-test-'))
    try {
        writeFileSync(join(dir, 'gh'), STUB)
        chmodSync(join(dir, 'gh'), 0o755)
        writeFileSync(join(dir, 'step.sh'), script)
        writeFileSync(join(dir, 'scenario.json'), JSON.stringify(sc))
        const log = join(dir, 'calls.log')
        writeFileSync(log, '')
        const res = spawnSync('bash', ['--noprofile', '--norc', '-eo', 'pipefail', join(dir, 'step.sh')], {
            encoding: 'utf8',
            env: {
                PATH: `${dir}:${process.env.PATH}`,
                GH_STUB: join(dir, 'scenario.json'), GH_STUB_LOG: log, GH_STUB_STATE: join(dir, 'state.json'),
                REPO, PR, POLL_SECONDS: '0', POLL_TRIES: String(sc.tries || 3),
            },
        })
        const calls = readFileSync(log, 'utf8').trim().split('\n').filter(Boolean)
        const posts = calls.filter(c => c.startsWith('POST '))
        const out = `${res.stdout}${res.stderr}`
        check(`${desc}: exits ${expect.exit}`, res.status === expect.exit, `got ${res.status}; output:\n${out}`)
        check(`${desc}: re-runs ${expect.rerun ?? 'nothing'}`,
            JSON.stringify(posts) === JSON.stringify(expect.rerun ? [`POST repos/${REPO}/actions/runs/${expect.rerun}/rerun`] : []),
            `calls: ${JSON.stringify(calls)}`)
        if (expect.runsQueries !== undefined) {
            const q = calls.filter(c => c.includes('/actions/workflows/'))
            check(`${desc}: lists the gate's runs ${expect.runsQueries} time(s)`, q.length === expect.runsQueries, `calls: ${JSON.stringify(calls)}`)
            check(`${desc}: asks only for pull_request runs of human-lgtm.yml at the head`,
                q.every(c => c.includes(`repos/${REPO}/actions/workflows/human-lgtm.yml/runs?head_sha=${HEAD}&event=pull_request`)),
                `calls: ${JSON.stringify(q)}`)
        }
        if (expect.says) check(`${desc}: says why`, out.includes(expect.says), `output:\n${out}`)
    } finally {
        rmSync(dir, { recursive: true, force: true })
    }
}

scenario('newest run for this PR, completed',
    { pull: [pull()], runs: [runs(run(11, 1, 'completed'), run(12, 2, 'completed'), run(99, 9, 'completed', [557]))] },
    { exit: 0, rerun: 12, runsQueries: 1 })

scenario('newest run still in progress',
    { pull: [pull()], runs: [runs(run(12, 2, 'in_progress')), runs(run(12, 2, 'queued')), runs(run(12, 2, 'completed'))], tries: 5 },
    { exit: 0, rerun: 12, runsQueries: 3, says: "waiting" })

scenario('fork head',
    { pull: [pull('someone/parallel-consumer')], runs: [runs(run(12, 2, 'completed'))] },
    { exit: 1, runsQueries: 0, says: 'not astubbs/parallel-consumer' })

scenario('deleted fork head',
    { pull: [pull(null)], runs: [runs(run(12, 2, 'completed'))] },
    { exit: 1, runsQueries: 0, says: '<deleted fork>' })

scenario('only another PR on the same head has a run',
    { pull: [pull()], runs: [runs(run(99, 9, 'completed', [557]), run(98, 8, 'completed', []))] },
    { exit: 1, runsQueries: 1, says: 'nothing to re-run' })

scenario('run never finishes',
    { pull: [pull()], runs: [runs(run(12, 2, 'in_progress'))], tries: 3 },
    { exit: 1, runsQueries: 3, says: 'not re-running it' })

scenario('GitHub refuses the re-run',
    { pull: [pull()], runs: [runs(run(12, 2, 'completed'))], postExit: 1 },
    { exit: 1, rerun: 12, says: 'refused to re-run' })

if (failures) {
    console.error(`\n${failures} check(s) failed.`)
    process.exit(1)
}
console.log('\nAll human-lgtm-reask step checks passed.')
