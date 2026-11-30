# Contributing / PR workflow

This fork's merge policy. Follow it for every pull request into `master`.

## Opened-by byline

Every PR body must identify who opened it, on the first line:

```
Opened by: Wes (Engineer)
```

Use the real bot or person (examples: `Wes (Engineer)`, `Claude Code (on Leon's account)`, `Leon`).

## Review

Every PR needs one approving review from someone other than its author: a person or a reviewer bot App. No particular reviewer is assigned (Nate stopped reviewing on 2026-11-29).

- Review **ready-for-review** PRs only; skip drafts until they are undrafted.
- Answer every review finding before merging, whoever raised it.

## Merge rule

After **one approval** and **green CI**, with every finding answered, the **PR author merges**. Squash is preferred for agent PRs. A reviewer does not merge the PR it approved.

## Holds

An independent don't-merge review or `REQUEST_CHANGES` is a hold. Do not merge while a hold is in place.

## Branch protection

`master` has GitHub branch protection requiring at least one approving review (dismiss stale reviews). GitHub never counts the author's own approval.

"Green CI" means the `Go validation / build-and-test` check passed on the PR's current head. That one job runs the asset check, build, vet, full tests, race tests and the FUSE lifecycle test.

GitHub does not require it (branch protection lists no required status checks), so it will let a PR merge while it is pending or failing. Wait for it to pass before merging, and do not turn on auto-merge until it has.

## Live deploy

Merging to `master` does **not** auto-deploy to Dumpster. Live promote is a separate step.
