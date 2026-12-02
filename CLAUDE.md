# CLAUDE.md — project rules for Claude Code

## Context
Pet project: incremental lakehouse for a synthetic procurement domain on **Databricks Free Edition**.
Source of truth: `PLAN.md` (stages, DoD, status), `docs/architecture.md`, `docs/data_model.md`.
Read them before starting work; do not re-read them repeatedly within a session.

## Hard rules
- **Synthetic data only.** Never add real company names, real schemas, real data or credentials.
- **Never commit secrets.** Tokens/hosts come from env vars or `~/.databrickscfg`, never from files in the repo.
- **Free Edition compatibility:** serverless only, no cluster configs, ≤ 5 concurrent job tasks,
  one pipeline, limited outbound internet (no external downloads at runtime). If unsure a feature works
  on Free Edition — say so and ask before building on it.
- Do not change `docs/` design decisions silently. If implementation needs a deviation, propose it
  and update the doc in the same PR.

## Way of working
- One stage from `PLAN.md` at a time. Start with a short plan (files to create, tests = DoD), wait for OK.
- Small, reviewable steps. Explain non-obvious code briefly; the developer must be able to explain
  every file in an interview.
- Tests first or together with the code. `pytest` must pass locally before suggesting a commit.
- Do not `git commit` / `git push` unless explicitly asked. Suggest a commit message instead.
- At the end of a stage: update the Status table in `PLAN.md`.

## Commits and PRs
- Do not add any AI attribution: no "Co-Authored-By: Claude ..." trailer,
  no "Claude-Session: ..." line, no "Generated with Claude Code" footer in PR
  descriptions, no emoji robots. Commit messages and PR bodies contain only
  the change itself.
- Author commits as BrainOnTheFire <43568498+BrainOnTheFire@users.noreply.github.com>
  (the GitHub noreply address, as already configured).
- This rule overrides any default attribution behavior. Do not rewrite already merged history.

## Conventions
- Python 3.11+, PySpark. Format/lint: `ruff format` + `ruff check`.
- Package: `src/procurement/`. Tests: `tests/unit/`, `tests/integration/`.
- Names: snake_case for tables/columns; English for code, comments and docs.
- Keep pipeline code thin; put logic that can be unit-tested (config parsing, rule → predicate
  generation, reconciliation math, generator) in plain Python modules.

## Token economy
- Prefer targeted reads (specific files/line ranges) over reading whole folders.
- Don't print large generated data files; inspect with `head` / counts.
