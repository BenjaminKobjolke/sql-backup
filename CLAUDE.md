# Version
3

# Coding Rules (Pointer)

This project's rules live in two files in the project root:

- `CODING_RULES.md` — code quality and conventions. BINDING for all code work in
  this repository, always.
- `IMPLEMENTATION_FLOW.md` — the end-to-end flow to follow when planning and
  implementing a change (checks, gates, Definition of Done).

MANDATORY: Before writing or editing ANY code, you MUST Read BOTH files in full
**in the current session**. Do not rely on memory of a previous session, a
summary, or partial reads.

If you are about to make a code change and have not read both files in this
session: STOP, read them, then continue.

An external tool may orchestrate the implementation itself. When a skill or run
states that the implementation is orchestrated, ignore `IMPLEMENTATION_FLOW.md`
entirely — the orchestrator runs those steps as its own phases. `CODING_RULES.md`
stays binding either way.

Next to `CODING_RULES.md`, apply also writes `CODING_RULES_PLAN.md`,
`CODING_RULES_REVIEW.md` and `CODING_RULES_CODE.md`. When an orchestrator's run
instructions name one of these step files, that file replaces `CODING_RULES.md`
for that run; without such an instruction, `CODING_RULES.md` stays binding in full.

Do not inline rules back into this file and do not use `@import` for either file —
they are intentionally referenced, not imported.


# SQL Backup Tool

## Build / Run / Test Commands
- Install: `install.bat` or `uv sync --all-extras`
- Run: `uv run sqlbackup --backup --config <name> --path <file.sql>`
- Run: `uv run sqlbackup --push --config <name> --path <file.sql>`
- Run: `uv run sqlbackup --execute --config <name> --path <file.sql>` (run a SQL file against an existing DB; add `--dry-run` to preview without connecting)
- Run: `uv run sqlbackup --execute --config <name> --path <folder> --backup-path <file.sql> --incremental 30 --zip` (pick a revision from a folder, newest preselected / `--yes` for newest without prompting; back up first)
- Test all: `uv run pytest tests/ -v`
- Test single: `uv run pytest tests/test_config.py -v`
- Lint: `uv run ruff check src/ tests/`
- Format: `uv run ruff format src/ tests/`
- Type check: `uv run mypy src/`

## Code Style & Conventions
- Python 3.11+, strict mypy, ruff for linting
- Frozen dataclasses for config objects
- Custom exception hierarchy in `exceptions.py`
- String constants centralized in `constants.py`
- pymysql with raw SQL (not SQLAlchemy) — DDL faithfulness requires it
- TDD: tests first, implementation second
- Batched INSERTs (1000 rows default) for memory efficiency
- Server-side cursors for large table iteration

## Code Analysis

After implementing new features or making significant changes, run the code analysis:

```bash
powershell -Command "cd 'D:\GIT\BenjaminKobjolke\sql-backup'; cmd /c '.\tools\analyze_code.bat'"
```

Fix any reported issues before committing.

## Project Structure
- `src/sqlbackup/` — main package
- `tests/` — pytest test suite
- `configs/` — JSON credential files (gitignored, copy from `configs_example/`)
- `configs_example/` — example config template (committed)
- `docs/` — one markdown file per CLI command (`BACKUP.md`, `PUSH.md`, `EXECUTE.md`, `COPY.md`); README.md links to these instead of duplicating usage docs

This project's code directory is src/.
