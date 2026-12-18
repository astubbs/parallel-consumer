#!/usr/bin/env node
// Copyright (C) 2026 Antony Stubbs and contributors
//
// Self-test for bin/find-linkage-errors-in-test-reports.mjs, the linkage check in
// bin/ci-built-against-default-run-on-kafka.sh. The pure scan is exercised on small report bodies;
// the CLI (walking, exit codes, the message) is exercised by spawning the real script against a
// throwaway fixture directory.
//
// THE CASE THAT MATTERS MOST is the passing test whose LOGGED output carries NoClassDefFoundError:
// ControlLoopErrorIsFatalNotSilentTest and CommitResponseTimeoutSymptomTest do exactly that on
// purpose, so a scan that read text rather than failure elements would fail every green run. It is
// also why a failure element's markup is planted INSIDE system-out: the CDATA must be lifted before
// elements are matched, or logged text could forge one.

import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { spawnSync } from 'node:child_process'
import { findLinkageErrors } from './find-linkage-errors-in-test-reports.mjs'

let failures = 0
const check = (desc, actual, expected) => {
    if (JSON.stringify(actual) === JSON.stringify(expected)) console.log(`ok    ${desc}`)
    else { console.error(`FAIL  ${desc}\n        expected: ${JSON.stringify(expected)}\n        actual:   ${JSON.stringify(actual)}`); failures++ }
}
const contains = (desc, haystack, needle) => {
    if (haystack.includes(needle)) console.log(`ok    ${desc}`)
    else { console.error(`FAIL  ${desc}\n        expected to contain: ${JSON.stringify(needle)}\n        actual:\n${haystack}`); failures++ }
}

const suite = (cases) => `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="x.Suite" tests="1">
  <properties><property name="java.class.path" value="kafka-clients-4.4.0.jar"/></properties>
${cases}
</testsuite>
`
const testcase = (name, inner = '') => inner
    ? `  <testcase name="${name}" classname="x.Suite" time="0.1">${inner}</testcase>`
    : `  <testcase name="${name}" classname="x.Suite" time="0.1"/>`

const NSME_ERROR = testcase('callsAMovedMethod',
    `<error message="'void org.apache.kafka.Foo.bar()'" type="java.lang.NoSuchMethodError"><![CDATA[java.lang.NoSuchMethodError: 'void org.apache.kafka.Foo.bar()'
\tat x.Suite.callsAMovedMethod(Suite.java:10)]]></error>`)

const LOGGED_ONLY = testcase('throwsNoClassDefFoundErrorOnPurpose',
    `<system-out><![CDATA[ERROR control loop died: java.lang.NoClassDefFoundError: org/apache/kafka/Gone
<error type="java.lang.NoClassDefFoundError">forged by logged text</error>
Caused by: java.lang.ClassNotFoundException: org.apache.kafka.Gone]]></system-out>
    <system-err><![CDATA[java.lang.NoSuchMethodError: also only logged]]></system-err>`)

// ---- findLinkageErrors (pure) -------------------------------------------------------------------

check('a NoSuchMethodError recorded as <error> type is found',
    findLinkageErrors(suite(NSME_ERROR)).map((h) => [h.testName, h.error, h.element, h.via]),
    [['callsAMovedMethod', 'java.lang.NoSuchMethodError', 'error', 'type']])

check('linkage names only in system-out/system-err of a PASSING test are not a hit',
    findLinkageErrors(suite(LOGGED_ONLY)), [])

check('a plain assertion failure is not a hit',
    findLinkageErrors(suite(testcase('assertsWrong',
        '<failure message="expected 1" type="org.opentest4j.AssertionFailedError"><![CDATA[expected 1 but was 2]]></failure>'))), [])

check('a linkage error WRAPPED by the code that caught it is found via its Caused by line',
    findLinkageErrors(suite(testcase('wrapsIt',
        `<error message="boom" type="java.util.concurrent.ExecutionException"><![CDATA[java.util.concurrent.ExecutionException: boom
Caused by: java.lang.NoClassDefFoundError: org/apache/kafka/Gone]]></error>`))).map((h) => [h.error, h.via]),
    [['java.lang.NoClassDefFoundError', 'cause of java.util.concurrent.ExecutionException']])

check('a retried-then-passed linkage error (<flakyError>) is found - the case a green Maven run hides',
    findLinkageErrors(suite(testcase('passedOnRetry',
        '<flakyError message="m" type="java.lang.IncompatibleClassChangeError"><stackTrace>t</stackTrace></flakyError>')))
        .map((h) => [h.element, h.error]),
    [['flakyError', 'java.lang.IncompatibleClassChangeError']])

check('a self-closing <error type=...> is found, and a quoted > in an attribute does not break the scan',
    findLinkageErrors(suite(testcase('gt', '<error message="a > b" type="java.lang.VerifyError"/>'))).map((h) => h.error),
    ['java.lang.VerifyError'])

check('UnsatisfiedLinkError is deliberately not a Kafka linkage error',
    findLinkageErrors(suite(testcase('nativeLib', '<error type="java.lang.UnsatisfiedLinkError"/>'))), [])

check('a passing self-closing testcase next to a failing one: only the failing one is named',
    findLinkageErrors(suite(testcase('passes') + '\n' + NSME_ERROR)).map((h) => h.testName),
    ['callsAMovedMethod'])

// ---- the CLI, against fixture directories -------------------------------------------------------

check('a failure element inside an XML comment is not a hit, including a comment opener rebuilt by one removal pass',
    findLinkageErrors(suite('<!-<!-- x -->- ' + NSME_ERROR + ' -->' + testcase('passes'))), [])

const script = fileURLToPath(new URL('./find-linkage-errors-in-test-reports.mjs', import.meta.url))
const run = (...args) => {
    const r = spawnSync(process.execPath, [script, ...args], { encoding: 'utf8' })
    return { status: r.status, out: r.stdout + r.stderr }
}
const root = mkdtempSync(join(tmpdir(), 'linkage-reports-'))
try {
    const green = join(root, 'green', 'mod', 'target', 'surefire-reports')
    mkdirSync(green, { recursive: true })
    writeFileSync(join(green, 'TEST-x.Suite.xml'), suite(LOGGED_ONLY))
    writeFileSync(join(green, 'x.Suite.txt'), 'java.lang.NoSuchMethodError in a non-XML report file')
    const g = run(join(root, 'green'))
    check('CLI: a green tree whose only linkage text is logged output passes (exit 0)', g.status, 0)
    contains('CLI: the pass line counts the reports it read', g.out, '(1 reports)')

    const red = join(root, 'red', 'mod', 'target', 'failsafe-reports')
    mkdirSync(red, { recursive: true })
    writeFileSync(join(red, 'TEST-x.Suite.xml'), suite(testcase('passes') + '\n' + NSME_ERROR))
    const r = run(join(root, 'red'))
    check('CLI: a recorded NoSuchMethodError fails (exit 1)', r.status, 1)
    contains('CLI: the failure names class, test and error type', r.out, 'x.Suite#callsAMovedMethod: java.lang.NoSuchMethodError')
    contains('CLI: the failure says what it means', r.out, 'a class built against the default Kafka failed to link on the override version')

    const f = run(join(red, 'TEST-x.Suite.xml'))
    check('CLI: a report FILE argument is read as given', f.status, 1)

    const empty = join(root, 'empty')
    mkdirSync(empty)
    check('CLI: no reports at all is cannot-run (exit 2), never a pass', run(empty).status, 2)
    check('CLI: a missing path is cannot-run (exit 2)', run(join(root, 'nope')).status, 2)
    check('CLI: no arguments is cannot-run (exit 2)', run().status, 2)
} finally {
    rmSync(root, { recursive: true, force: true })
}

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1) }
console.log('\nall cases passed')
