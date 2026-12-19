// Copyright (C) 2026 Antony Stubbs and contributors

// Unit tests for pr-checklist-gate.js, run by the `repo: hygiene` job before the gate itself.
// Plain node, no dependencies, no runner: `node .github/scripts/pr-checklist-gate.test.js`.
// Exits non-zero on the first sign of trouble, so a broken gate fails CI loudly.

"use strict";

const assert = require("assert");
const fs = require("fs");
const path = require("path");
const { evaluateChecklist, formatFailure } = require("./pr-checklist-gate.js");

let failures = 0;
function test(name, fn) {
  try {
    fn();
    console.log(`  ok  ${name}`);
  } catch (error) {
    console.log(`FAIL  ${name}\n      ${error.message.replace(/\n/g, "\n      ")}`);
    failures++;
  }
}

const passes = body => assert.deepStrictEqual(evaluateChecklist(body).offenders, [],
  `expected no offenders in:\n${body}`);
const offends = body => assert.strictEqual(evaluateChecklist(body).offenders.length, 1,
  `expected exactly one offender in:\n${body}`);

// The real template, read rather than copied, so a template edit is tested the moment it lands.
const TEMPLATE = fs.readFileSync(
  path.join(__dirname, "..", "PULL_REQUEST_TEMPLATE.md"), "utf8");
const TEMPLATE_BOXES = TEMPLATE.split(/\r?\n/).filter(l => /^\s*[-*]\s*\[ \]/.test(l));

const CE_BOX = "- [ ] Ran `ce-simplify` and `ce-code-review` locally - or `N/A - <reason>`";
const DOCS_BOX = "- [ ] Docs updated - or `N/A`";

console.log("the untouched template resolves nothing");

test("the template still has boxes to test (guards the read above)", () =>
  assert.ok(TEMPLATE_BOXES.length >= 6, `found ${TEMPLATE_BOXES.length} box(es) in the template`));

test("every box in the real template, left untouched, is an offender", () =>
  assert.deepStrictEqual(evaluateChecklist(TEMPLATE).offenders.length, TEMPLATE_BOXES.length,
    "a template box that passes before the author touches it is a vacuous pass:\n" +
    TEMPLATE_BOXES.filter(b => evaluateChecklist(b).offenders.length === 0).join("\n")));

test("the ce-simplify box with its `N/A - <reason>` offer untouched is an offender", () =>
  offends(CE_BOX));

test("the docs box with its bare `or N/A` offer untouched is an offender", () =>
  offends(DOCS_BOX));

test("an unfilled placeholder without backticks is still an offender", () =>
  offends("- [ ] Ran it - N/A - <reason>"));

console.log("an answer the author wrote resolves the box");

test("a ticked box passes, even with the offer left in", () =>
  passes(CE_BOX.replace("[ ]", "[x]")));

test("an upper-case X ticks too", () =>
  passes(CE_BOX.replace("[ ]", "[X]")));

test("the @claude-review N/A the template recommends passes", () =>
  passes("- [ ] Ran `ce-simplify` and `ce-code-review` locally - N/A - asked for @claude review on the PR instead"));

test("filling in the reason inside the offer's backticks passes", () =>
  passes("- [ ] Ran `ce-simplify` and `ce-code-review` locally - or `N/A - docs only`"));

test("an N/A typed after the offer passes", () =>
  passes(DOCS_BOX + " - N/A, nothing user-visible"));

test("a bare N/A the author typed still passes (the existing rule, unchanged)", () =>
  passes("- [ ] Tests added/updated - N/A"));

test("NA without a slash still counts, as before", () =>
  passes("- [ ] Tests added/updated - NA, docs only"));

test("an honest 'not yet' without an N/A is still an offender", () =>
  offends("- [ ] Ran `ce-simplify` and `ce-code-review` locally - not yet; review to be requested"));

test("N/A inside a word does not count", () =>
  offends("- [ ] Tests added - see NAMESPACE"));

console.log("presence and the failure message");

test("a body with no boxes reports zero boxes and fails", () => {
  const result = evaluateChecklist("## Description\n\nNo checklist here.");
  assert.strictEqual(result.boxes, 0);
  assert.match(formatFailure(result), /No PR checklist found/);
});

test("a fully resolved checklist formats as a pass", () =>
  assert.strictEqual(formatFailure(evaluateChecklist(CE_BOX.replace("[ ]", "[x]"))), null));

test("the failure names each offending box", () => {
  const message = formatFailure(evaluateChecklist(TEMPLATE));
  for (const box of TEMPLATE_BOXES) assert.ok(message.includes(box.replace(/^\s*[-*]\s*\[ \]\s*/, "")),
    `missing from the failure: ${box}`);
});

test("an empty body fails without throwing", () =>
  assert.strictEqual(evaluateChecklist(undefined).boxes, 0));

if (failures) {
  console.log(`\n${failures} test(s) failed`);
  process.exit(1);
}
console.log("\nall pr-checklist-gate tests passed");
