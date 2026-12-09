---
name: dashboard-pr
description: "Prepare and commit a Ceph Manager Dashboard change for a pull request: run the checks, record an automated Cypress demo against Cephalobox, write a Ceph-style commit message, get the user's approval, then create a signed commit (git commit -s) and print the PR description. Use when the user asks to commit, create or open a PR, record a demo for a PR, sign the commit, or finish and publish dashboard work. Works after dashboard-dev, dashboard-test and dashboard-review."
---

# Dashboard PR: demo, sign and commit

Turn finished dashboard work into a signed commit and a PR-ready description with a demo recording.

Standards: [STANDARDS.md](../STANDARDS.md). Upstream rules: `SubmittingPatches.rst` and `doc/dev/developer_guide/ai-coding-assistants.rst` at the repository root.

Companion skills: `dashboard-dev`, `dashboard-test` (run Cephalobox and the checks), `dashboard-review` (read-only review before committing).

## Hard rules

- **Never commit or push without the user's explicit approval of the exact commit message.**
- **Never push, open the PR, or upload anything.** Stop after the local commit and hand over the PR text.
- **Every commit must be signed off:** use `git commit -s`. Verify the `Signed-off-by:` trailer afterwards.
- Never use `--no-verify`, `--amend` on commits you did not create in this session, or force operations.
- Stage only files that belong to this change. Never stage secrets, `.env`, `.bob/mcp.json`, `cypress/videos/`, `cypress/screenshots/`, or build output (`dist/`).
- Do not claim a check passed unless you ran it and saw the result.

## Workflow

### 1. Scope the change

1. Run `git status` and `git diff HEAD --stat`.
2. Separate files that belong to this change from unrelated or untracked files (plans, scratch notes, binaries such as `src/cephadm/cephadm`). List the unrelated ones and leave them unstaged.
3. If the change mixes logical changes (for example a feature plus a skills update), propose one commit per logical change, as `SubmittingPatches.rst` asks.

### 2. Run the checks (once, and only what is needed)

Do not re-run a check that already passed in this session on the same files (for example, `dashboard-test` just ran it). Say which results you reuse. Run only what is missing or stale, and keep the output short.

Use the command matrix in [STANDARDS.md](../STANDARDS.md#testing). For frontend changes, run the narrow checks on the changed files, not the full suite:

```bash
cd src/pybind/mgr/dashboard/frontend
npx prettier --check $(git diff HEAD --name-only --relative -- . | grep -E '\.(ts|html|scss)$')
npx jest --findRelatedTests $(git diff HEAD --name-only --relative -- . | grep -E '\.ts$')
```

Run the full `npm run lint` once, only when no earlier lint result covers the final state of the files. Never run `npm run test:ci` here; it is the slowest check and CI covers it.

Fix real failures before continuing. Hand back to `dashboard-dev` or `dashboard-test` when production code or tests need work.

### 3. Record the demo (UI features)

Skip only for changes with no visible UI behavior, and say so in the PR text.

**Always record through `scripts/record-demo.sh`.** Do not run `npm ci`, `npm run build`, `podman compose` or `cypress run` by hand for the demo. The script does all of it, skips steps that are not needed, and prints only a short log.

1. Make sure a demo spec exists in `frontend/cypress/demo/*.demo.ts`. Demo specs are not part of the regular e2e suite (they do not match `*-spec.ts`). Copy `osds-url-filter.demo.ts` as the template:
   - Walk through the user flow end to end, with a `pause()` between steps so the recording is readable.
   - Change cluster state through the REST API in `before`, and always restore it in `after`.
   - Use text and class selectors. `[data-test-id]` written as an Angular property binding is not a DOM attribute.
2. Record it:

   ```bash
   src/pybind/mgr/dashboard/skills/dashboard-pr/scripts/record-demo.sh [--spec cypress/demo/<name>.demo.ts] [--pause 2500]
   ```

   Without `--spec`, the script uses the most recently modified `cypress/demo/*.demo.ts`. It runs `npm ci` only when dependencies changed, builds the UI only when `src/` is newer than `dist/`, restarts Cephalobox (found through `$CEPH_DEV_DIR` or `../ceph-dev`) only after a rebuild or when it is down, waits for the dashboard, runs Cypress headless with `KEEP_VIDEO=true`, and converts the MP4 to a GIF with ffmpeg. Build and Cypress output goes to a temp log; only the tail is printed on failure. Use `--force` to rebuild anyway, and `--skip-build --skip-restart` when the running Cephalobox already serves the current build.
3. The run must pass. A failing demo means the feature or the demo is wrong: fix it, do not skip it. Look at the failure screenshot in `frontend/cypress/screenshots/`.
4. Report the output paths and sizes (`frontend/cypress/videos/<name>.mp4` and `.gif`). GitHub accepts an MP4 up to 10 MB by drag and drop into the PR description. These files are git-ignored and are attached by the user, not committed.

Known environment issue: some IDE terminals export `ELECTRON_RUN_AS_NODE=1`, which makes Cypress exit with no output. The script unsets it; do the same for manual runs (`env -u ELECTRON_RUN_AS_NODE npx cypress ...`).

### 4. Draft the commit message

Format (from `SubmittingPatches.rst`):

```
mgr/dashboard: <imperative summary, max 72 characters>

<Longer description: what changed and why, wrapped at ~72 columns.>

Fixes: https://tracker.ceph.com/issues/<id>

Assisted-by: <AGENT_NAME>
Signed-off-by: <git user.name> <git user.email>
```

- Title: component prefix (`mgr/dashboard:`), imperative mood, no trailing period.
- `Fixes:` is required for bug fixes. For features, ask for a tracker URL, or leave the line out when none exists. Never invent a ticket number.
- `Assisted-by:` names the AI tool only, for example `Assisted-by: IBM-Bob`. Do not include the tool or model version, and do not ask the user for it.
- The `Signed-off-by:` line is added by `git commit -s` from `git config user.name` and `user.email`. Check both are set with `git config --get user.name` and `git config --get user.email`. Stop and ask if either is empty.

### 5. Get approval (mandatory gate)

Show the user, in one message:

1. The files that will be staged, and the files deliberately left out.
2. The full commit message exactly as it will be committed, including trailers.
3. The check results and the demo status.

Then ask for approval (approve as is, edit the message, or cancel). Do not commit before an explicit approval. If the user edits the message, show the final text and approve again only if it changed materially.

### 6. Commit

```bash
git add <explicit file list>
git commit -s -F <message-file>
git log -1 --format=%B
git show --stat HEAD
```

- Write the approved message to a temporary file outside the repository (for example under `/tmp`) and pass it with `-F`; delete it afterwards.
- Confirm that the last line of the message is `Signed-off-by: <name> <email>` and that the author matches `git config`. If the trailer is missing, fix it with `git commit --amend -s --no-edit` on that commit only.
- If a pre-commit hook fails, fix the cause and create the commit again. Never bypass hooks.

### 7. Hand over the PR text

Do not push. Print a PR description based on `.github/pull_request_template.md`:

- Title: same as the commit title.
- Summary of the change and how it was verified (commands run, Cephalobox result).
- Demo: the path of the MP4/GIF to drag into the description.
- The checklist from the template with the right boxes ticked (tracker, Dashboard component impact, documentation, tests).

Tell the user the exact commands to publish (`git push <their-fork> <branch>`, then open the PR), and leave that step to them.

## Finish

Report: files committed, commit hash and title, `Signed-off-by` confirmation, checks run with results, demo files with sizes, and what was left unstaged.
