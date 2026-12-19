// Copyright (C) 2026 Antony Stubbs and contributors

// Makes .github/PULL_REQUEST_TEMPLATE.md's checklist binding on human PRs. The `repo: hygiene` job
// runs it; bot authors are exempted there, before this module is reached, because that decision
// reads the PR's author, not its body.
//
// Two rules:
//   1. The checklist must be PRESENT. A human PR with zero task-list items fails - otherwise
//      dropping the template is a silent bypass: no boxes, nothing unchecked, a vacuous pass.
//   2. Every box must be RESOLVED - ticked `[x]`, or left `[ ]` with an N/A the author wrote.
//
// "THE AUTHOR WROTE" IS THE WHOLE POINT OF THE PLACEHOLDER PATTERNS BELOW. The template offers the
// N/A alternative inline - "Docs updated - or `N/A`", "Ran `ce-simplify` ... - or `N/A - <reason>`"
// - and the N/A test used to be a bare /\bN\/?A\b/ over the box line, which that offer satisfies.
// So four of the template's six boxes passed UNTOUCHED, while an author who honestly replaced the
// offer with "not yet; review to be requested" failed: the gate rewarded leaving the box alone and
// punished answering it (astubbs/parallel-consumer#543's first runs are the observed case). The
// fix strips the template's own offers before looking for an N/A, so only one the author typed -
// or one whose `<reason>` they filled in - counts.
//
// The self-test pins this against the REAL template: every box in it, left untouched, must be an
// offender. A new template line that satisfies the gate before anyone touches it fails that test,
// which is the defect class this module exists to close rather than its one instance.
//
// Pulled out of the workflow so it can be unit tested; pr-checklist-gate.test.js runs first in CI.

"use strict";

// A markdown task-list item: "- [ ] text" / "* [x] text".
const BOX = /^\s*[-*]\s*\[( |x|X)\]\s*(.*)$/;

// An author's N/A, anywhere on the box line.
const NA_MARKER = /\bN\/?A\b/i;

// The template's own N/A offers, which say an N/A is ALLOWED and so must not count as one given:
//   - the bare offer, "or `N/A`", exactly as the template phrases it;
//   - any N/A whose reason is still an angle-bracket placeholder, "N/A - <reason>".
// Filling in the reason ("or `N/A - docs only`") leaves neither shape, so it resolves the box.
const TEMPLATE_NA_OFFERS = [
  /\bor\s+`N\/?A`/gi,
  /\bN\/?A\s*-\s*<[^<>]*>/gi,
];

// True when the box's text carries an N/A that is not one of the template's own offers.
function hasAuthorNa(text) {
  const withoutOffers = TEMPLATE_NA_OFFERS.reduce((t, offer) => t.replace(offer, ""), text);
  return NA_MARKER.test(withoutOffers);
}

// Reads every task-list box in a PR body. Returns the box count and the text of each box that is
// neither ticked nor carries an author-written N/A.
function evaluateChecklist(body) {
  let boxes = 0;
  const offenders = [];
  for (const line of (body || "").split(/\r?\n/)) {
    const m = line.match(BOX);
    if (!m) continue;
    boxes++;
    const checked = m[1].toLowerCase() === "x";
    const text = (m[2] || "").trim();
    if (!checked && !hasAuthorNa(text)) offenders.push(text || "(empty item)");
  }
  return { boxes, offenders };
}

// The failure message for a body, or null when it passes.
function formatFailure({ boxes, offenders }) {
  if (boxes === 0) {
    return "No PR checklist found - paste the checklist from .github/PULL_REQUEST_TEMPLATE.md and " +
      "resolve each box (tick `[x]` or mark `N/A - <reason>`). Bots are exempt; humans are not.";
  }
  if (offenders.length === 0) return null;
  return "Incomplete PR checklist - tick each box [x] or mark it 'N/A - <reason>' with a real " +
    "reason. The template's own `or N/A` text does not count: it says an N/A is allowed, not that " +
    "you gave one.\n" +
    offenders.map(o => `  - [ ] ${o}`).join("\n");
}

module.exports = { evaluateChecklist, formatFailure, hasAuthorNa, TEMPLATE_NA_OFFERS };
