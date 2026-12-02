---
name: review-tests
description: Independent review of the tests added or changed by a pull request, run by a reviewer that did not write them. Use when asked to review the tests of a PR or branch.
---

# Review tests (independent reviewer)

Procedure for principle 8 of the Test Design Principles in `AGENTS.common.md`. The rules live there; this file only says how to apply them. You review and propose. You do not edit the tests or the source of the pull request.

## 0. Rules to read first

Do not rely on them being already in your context. Before anything else read, from this repository's checkout and only these sections, not the whole files:

- `AGENTS.common.md`: "Test Design Principles" and "Reporting Confidence".
- `AGENTS.repo.md`: "Test Design Principles" (tolerances, isolation, markers) and "Test Assets and CI Selection".

If a file or section cannot be read, report it and stop. The rules are not copied into this skill on purpose: they would diverge.

## 1. Inputs (nothing else)

- The linked issue and its acceptance criteria: `gh pr view <n> --json closingIssuesReferences`, then `gh issue view <issue>`. Use the PR text only if no issue is linked, and label the criteria as inferred.
- The public API diff: changed signatures, docstrings, `CHANGELOG.md`.
- The added or changed tests.
- The existing `tests/` tree and `tests/conftest.py`.

Get the diff restricted to tests and public API, never the whole commit: `git diff <base>..<head> -- tests/ CHANGELOG.md <public API files>` (a plain `git show` or `git diff` also prints the implementation and the commit narrative).

Do not read the author's description of the tests, the commit narrative or the implementation to decide what a test should assert. Read the implementation only in step 5, to choose the lines to break. If the issue has no acceptance criteria, report it and derive the behaviours from the public API, labelling them as inferred.

## 2. Behaviour map

List the behaviours the issue requires. For each test, name the behaviour it protects. A test that maps to none is a candidate for `drop`.

## 3. Redundancy

For each new test, search `tests/` for an existing test that already owns the behaviour (same entry point, same dataset). Verdict `merge into <test>` when it can be extended or parametrized.

## 4. Oracle independence

Flag tests that copy logic from the source to compute the expected value, regenerate references from the new code, widen a tolerance, mock the unit under test, or assert only that something ran (`is not None`, no value).

## 5. Sensitivity (manual mutation)

1. Create a scratch worktree of the branch (`git worktree add <path> <commit> --detach`); never edit the checkout of the author. Select code with `PYTHONPATH` as in the worktree rules; do not install into a shared environment.
   - Before mutating, run `python -c "import aqua.core; print(aqua.core.__file__)"` with that `PYTHONPATH`: it must print the scratch worktree. If the import fails because the environment has an older `smmregrid`, add the `smmregrid` checkout to `PYTHONPATH` (read-only) and say so in the report.
   - Test assets: symlink the main clone's `AQUA_tests` into the worktree (it must be listed in `.git/info/exclude`) and remove the symlink before `git worktree remove`.
2. Choose 3–5 changed source lines that carry behaviour, and vary the kind of mutation: flip a comparison, swap `min`/`max`, change a constant up and down, drop a guard or a call such as `log_history`, pick the wrong operand or dtype. Prefer parameter-space mutations (constants, dtype or operand choice) over cosmetic ones.
3. For each line, break it with one small edit, run only the tests that should cover it (e.g. `pytest -k <class> -q -p no:cacheprovider`), record pass or fail, then restore with `git checkout -- <file>`. A small script that replaces a string (asserting it occurs exactly once) and restores with `git checkout` is faster and safer than manual edits.
4. A mutation that no test catches is a finding: name the line, the edit and the behaviour left unprotected.
5. Remove the scratch worktree with `git worktree remove`. Confirm the branch is untouched with `git status`.

## 6. Cost and rules

Heavy retrievals or `rebuild=True` for one assertion, `sleep`, unseeded random data, missing or wrong marker, writes outside `tmp_path`, non-parametrized grids.

## 7. Report

One table, one row per added or changed test, sorted by priority. Add rows marked "existing" for tests already in the tree that also constrain the changed behaviour, since they decide whether a mutation is caught:

| Test | Behaviour | Verdict | Priority | Confidence | Why |
|---|---|---|---|---|---|

- Verdict: `keep`, `merge into <test>`, `drop` or `strengthen`.
- Priority: serious, high, low, negligible.
- Confidence: Verified, High, Medium or Low with its basis, as in "Reporting Confidence" in `AGENTS.common.md`. A sensitivity result you ran is Verified; a redundancy judgment from reading is High at most.

After the table add a short list of unprotected behaviours found in step 5 and of acceptance criteria with no test. If everything is fine, say so in one line; do not invent findings.
