## Summary

## Docs impact

- [ ] Owning canonical doc(s) updated: docs/architecture/<...>.md
- [ ] Open question added/resolved (if applicable): Q-<AREA>-<N>
- [ ] `Docs-Impact: docs/...` recorded in commit body (or `Docs-Impact: none - <reason>`)
- [ ] If replacing a design: old concept list, zero-hit grep evidence, affected INV/tests listed

## Design checklist

- [ ] Conclusion has a single canonical home; no duplicated rules/decisions
- [ ] Spec records current facts only; no decision-record/decision-log file added
- [ ] No conflict remains between code and docs (or conflict reported to user)
- [ ] Affected `INV-*` IDs are unchanged or updated with tests citing them
- [ ] Change is within docs/roadmap.md v0 scope, or approved by user
- [ ] v0 compatibility not added (old data directories rejected)
- [ ] `python3 scripts/check_docs.py` passes
- [ ] `python3 scripts/check_deps.py` and `--self-test` pass
- [ ] Relevant tests pass (Mock driver / injected clock for deterministic tests)
