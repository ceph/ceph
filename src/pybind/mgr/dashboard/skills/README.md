# Dashboard AI Skills

Four cooperating skills for AI coding assistants working on the Ceph Manager Dashboard (`src/pybind/mgr/dashboard/`). They share one standards file so developers, testers, reviewers and committers get the same rules.

| Skill | Role | Edits files | Triggers on |
|-------|------|-------------|-------------|
| [`dashboard-dev`](dashboard-dev/SKILL.md) | Write code | yes | adding or changing dashboard `.ts`, `.html`, `.scss`, `.py` |
| [`dashboard-test`](dashboard-test/SKILL.md) | Write and run tests | yes | adding or changing tests, running lint and test commands |
| [`dashboard-review`](dashboard-review/SKILL.md) | Review changes | no (read-only) | code review, self-review, merge-readiness requests |
| [`dashboard-pr`](dashboard-pr/SKILL.md) | Record a demo, then create a signed commit and PR text | yes (git commit only, after approval) | commit, create a PR, record a PR demo, sign a commit |

Shared rules, command matrix, exemplars, severity guide and hand-offs: [`STANDARDS.md`](STANDARDS.md).

## How they work together

```
dashboard-dev  -->  dashboard-test  -->  dashboard-review  -->  dashboard-pr
      ^                   ^                     |
      |                   +---- missing tests --+
      +------ blockers / should-fix ------------+
```

- Each skill reads the same `STANDARDS.md` and uses the same severity terms: blocker, should-fix, suggestion, nit.
- Each skill names the others and says when to hand off, so more than one can be active in the same session.
- Only `dashboard-review` is read-only. It reports findings; fixes go back through `dashboard-dev` and `dashboard-test`.

## Example prompts

- "Add a column to the pool list showing the application" (dev)
- "Add tests for the new validator and run the frontend lint and unit tests" (test)
- "Run Cephalobox to test the new pool creation feature end-to-end" (test)
- "Review my dashboard changes" (review)
- "Add a REST endpoint for X, add tests, validate in Cephalobox, then review it" (dev, test, review)
- "Record a demo for this feature and commit it with a signed-off commit" (pr; always asks you to approve the commit message first)

## Layout

```
src/pybind/mgr/dashboard/skills/
  README.md
  STANDARDS.md
  dashboard-dev/SKILL.md
  dashboard-test/SKILL.md
  dashboard-review/SKILL.md
  dashboard-pr/SKILL.md
  dashboard-pr/scripts/record-demo.sh
```

The skill folders in this directory are the single source of truth. Skill files are tool-neutral: they describe actions (inspect the diff, read a file, run a command) and never name a specific tool's functions.

## Tool discovery

Assistants only load skills from their own folders, so each tool gets symlinks to the folders above instead of copies.

Currently wired up:

| Tool | Folder | Links |
|------|--------|-------|
| Bob | `.bob/skills/` | `dashboard-dev`, `dashboard-test`, `dashboard-review`, `dashboard-pr`, `STANDARDS.md` |

Each skill links to `../STANDARDS.md`. Some tools resolve that path from the symlink location instead of the real file, so every tool folder also needs a `STANDARDS.md` symlink next to the skill links.

To add another tool, create its skills folder at the repository root and add one relative symlink per skill, plus one for `STANDARDS.md`. For example, from the repository root:

```bash
mkdir -p <tool-skills-dir>
cd <tool-skills-dir>
for s in dashboard-dev dashboard-test dashboard-review dashboard-pr; do
  ln -s <relative-path-to-repo-root>/src/pybind/mgr/dashboard/skills/$s $s
done
ln -s <relative-path-to-repo-root>/src/pybind/mgr/dashboard/skills/STANDARDS.md STANDARDS.md
```

Use the folder name the tool documents, and adjust the relative path to match its depth. Symlinks work on Linux and macOS.

## Maintaining the skills

- Change rules in `STANDARDS.md` only; the skills summarize and link to it.
- Keep each skill's `name` equal to its folder name and keep a non-empty `description`; assistants ignore skills without one.
- Keep the `description` trigger-rich, because it decides when a skill is auto-invoked.
- Do not add tool-specific function names or per-tool copies of a skill.
