#!/usr/bin/env node
// Copyright (C) 2026 Antony Stubbs and contributors
//
// Reads surefire/failsafe XML reports and names every test whose RECORDED failure is a linkage
// error - the JVM refusing to link a class compiled against one kafka-clients against another. Used
// by bin/ci-built-against-default-run-on-kafka.sh, whose header owns why that lane exists
// (astubbs/parallel-consumer#539: classes Kafka moved broke an already-compiled jar while every
// recompiling lane stayed green).
//
// WHAT IT MATCHES. Only the failure ELEMENTS of a <testcase>: <error>, <failure>, and the rerun
// records surefire writes when retries are on - <rerunError>, <rerunFailure>, <flakyError>,
// <flakyFailure>. A hit is one of LINKAGE_ERRORS as the element's `type` attribute, or as a
// `Caused by:` line in the element's own stack trace (a linkage error wrapped by the code that
// caught it). UnsatisfiedLinkError is deliberately absent: it is a native-library problem, not a
// class built against one Kafka meeting another.
//
// WHAT IT DOES NOT READ: <system-out> and <system-err>. Two passing tests throw NoClassDefFoundError
// on purpose (ControlLoopErrorIsFatalNotSilentTest, CommitResponseTimeoutSymptomTest) and it lands in
// their logged output, and third-party libraries routinely log these names while probing optional
// classes. A text grep of the report would fail the first and could not tell the second from a real
// break. Scanning the logs with an exemption list was considered and declined: no green INTEGRATION
// reports were available to prove it quiet (CI does not upload them), and a false positive on a lane
// being promoted costs more than the case it would catch. So a linkage error that the code under
// test catches and only logs, in a test that still passes, is NOT caught here. Say so rather than
// let the name of this script imply otherwise.
//
// WHAT THAT ADDS OVER THE MAVEN EXIT CODE, honestly: with today's invocation a recorded failure also
// fails Maven, so on its own this check never turns a green run red. It does two things the exit code
// does not: on a red run it names the failure as a linkage error, which is the one diagnosis this lane
// exists to make; and it keeps the lane strict if the run is ever made tolerant - extra Maven args
// pass straight through, and `-Dsurefire.rerunFailingTestsCount` turns a linkage error that passes
// on retry into a <flakyError> under a green build, as `-Dmaven.test.failure.ignore` does for any
// failure.
//
// PARSING is a narrow scan, not a general XML parser (none is available in this tree, and bin/AGENTS.md
// forbids adding a dependency for it). CDATA sections are lifted out FIRST, so text inside a test's
// logged output can never be mistaken for an element; element bodies get their CDATA back afterwards
// for the `Caused by:` scan.
//
// Usage: node bin/find-linkage-errors-in-test-reports.mjs <report-file-or-directory>...
// A directory is walked for TEST-*.xml. EXIT CODES: 0 none found, 1 found, 2 cannot run (no
// arguments, an unreadable path, or no reports at all - finding nothing in nothing is not a pass).

import { readFileSync, readdirSync, statSync } from 'node:fs'
import { join } from 'node:path'
import { invokedDirectly } from './lib/invoked-directly.mjs'

export const LINKAGE_ERRORS = [
    'NoClassDefFoundError',
    'NoSuchMethodError',
    'NoSuchFieldError',
    'IncompatibleClassChangeError',
    'AbstractMethodError',
    'IllegalAccessError',
    'VerifyError',
    'ClassNotFoundException',
]

const FAILURE_ELEMENTS = ['error', 'failure', 'rerunError', 'rerunFailure', 'flakyError', 'flakyFailure']

// An attribute list that tolerates `>` inside a quoted value, which a bare [^>]* does not.
const ATTRS = `((?:[^>"']|"[^"]*"|'[^']*')*?)`
const LINKAGE = `java\\.lang\\.(${LINKAGE_ERRORS.join('|')})`
const TYPE_IS_LINKAGE = new RegExp(`^${LINKAGE}$`)
const CAUSED_BY_LINKAGE = new RegExp(`^\\s*Caused by: ${LINKAGE}\\b`, 'm')

const attribute = (attrs, name) => {
    const m = attrs.match(new RegExp(`\\b${name}\\s*=\\s*(?:"([^"]*)"|'([^']*)')`))
    return m ? (m[1] ?? m[2]) : ''
}

/** Every linkage error recorded as a failure element in one report's XML text. */
export function findLinkageErrors(xml) {
    const cdata = []
    let lifted = xml.replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, (_, body) => `\u0000${cdata.push(body) - 1}\u0000`)
    // Strip comments to a fixpoint: one pass can leave a new `<!--` behind where two fragments
    // meet (`<!-<!-- x -->- y -->`), and a comment opener that survives would hide real elements.
    for (let before; before !== lifted;) {
        before = lifted
        lifted = lifted.replace(/<!--[\s\S]*?-->/g, '')
    }
    const restore = (s) => s.replace(/\u0000(\d+)\u0000/g, (_, i) => cdata[Number(i)])
    const failure = new RegExp(`<(${FAILURE_ELEMENTS.join('|')})\\b${ATTRS}(?:/>|>([\\s\\S]*?)</\\1\\s*>)`, 'g')

    const hits = []
    for (const tc of lifted.matchAll(new RegExp(`<testcase\\b${ATTRS}(?:/>|>([\\s\\S]*?)</testcase\\s*>)`, 'g'))) {
        const [, tcAttrs, body = ''] = tc
        for (const el of body.matchAll(failure)) {
            const [, element, elAttrs, elBody = ''] = el
            const type = attribute(elAttrs, 'type')
            const cause = restore(elBody).match(CAUSED_BY_LINKAGE)
            const linkage = TYPE_IS_LINKAGE.test(type) ? type : cause ? `java.lang.${cause[1]}` : null
            if (linkage) {
                hits.push({
                    className: attribute(tcAttrs, 'classname'),
                    testName: attribute(tcAttrs, 'name'),
                    element,
                    error: linkage,
                    via: linkage === type ? 'type' : `cause of ${type || 'an untyped failure'}`,
                })
            }
        }
    }
    return hits
}

/** Report files under the given paths: files as given, directories walked for TEST-*.xml. */
export function reportFiles(paths) {
    const files = []
    const walk = (p) => {
        if (!statSync(p).isDirectory()) { files.push(p); return }
        for (const entry of readdirSync(p, { withFileTypes: true })) {
            const child = join(p, entry.name)
            if (entry.isDirectory()) walk(child)
            else if (/^TEST-.*\.xml$/.test(entry.name)) files.push(child)
        }
    }
    paths.forEach(walk)
    return files
}

function main(args) {
    if (args.length === 0) {
        console.error('usage: node bin/find-linkage-errors-in-test-reports.mjs <report-file-or-directory>...')
        return 2
    }
    let files
    try {
        files = reportFiles(args)
    } catch (e) {
        console.error(`find-linkage-errors-in-test-reports: cannot read ${e.path ?? 'a path'}: ${e.message}`)
        return 2
    }
    if (files.length === 0) {
        console.error(`find-linkage-errors-in-test-reports: no TEST-*.xml reports under ${args.join(' ')}`)
        return 2
    }
    const hits = files.flatMap((f) => findLinkageErrors(readFileSync(f, 'utf8')).map((h) => ({ ...h, file: f })))
    if (hits.length === 0) {
        console.log(`find-linkage-errors-in-test-reports: no linkage error recorded as a test failure (${files.length} reports)`)
        return 0
    }
    console.error(`find-linkage-errors-in-test-reports: FAILED - a class built against the default Kafka failed to link `
        + `on the override version (${hits.length} recorded in ${files.length} reports):`)
    for (const h of hits) {
        console.error(`    ${h.className}#${h.testName}: ${h.error} (<${h.element}>, ${h.via})  [${h.file}]`)
    }
    return 1
}

if (invokedDirectly(import.meta.url)) process.exit(main(process.argv.slice(2)))
