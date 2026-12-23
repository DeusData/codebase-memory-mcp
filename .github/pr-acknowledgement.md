<!--
  Posted automatically on every newly opened pull request by
  .github/workflows/pr-acknowledgement.yml

  EDIT THIS FILE to change what contributors are told. Blank it out to stop
  posting acknowledgements entirely — no workflow change needed.

  Keep it short, and keep it honest about what happens next. A promise of a
  timeline you will not meet is worse than no acknowledgement at all.
  If a review-status section is added here, remove it the moment it stops
  being true.
-->

Thanks for opening this — it has been seen.

This note is automated, but it is not a brush-off: it exists so you know what happens next instead of having to guess from silence.

**We aim to merge pull requests as quickly as possible.** What gets a PR merged fastest:

- **Get CI green**, or say which failures you believe are pre-existing.
- **Keep the change to one claim** and reference the issue it fixes (`Fixes #N`). Bundled features and refactors get split before they get merged, which costs you a round trip.
- **Add a test that fails without your change.** If this fixes a bug, a reproduction we can run is worth more than a description of the symptom.
- **Keep it rebased** on `main` — the tree moves quickly, and a conflicting branch cannot be reviewed as the diff you intended.
- Every commit needs a sign-off (`git commit -s`) — CI enforces DCO.

Changes to MCP tools, pipeline passes, the build system or dependencies need a short design discussion on the issue first — see [What Requires Explicit Maintainer Approval](https://github.com/DeusData/codebase-memory-mcp/blob/main/CONTRIBUTING.md#what-requires-explicit-maintainer-approval).

**It will not be closed for inactivity.** No stale bot touches pull requests here.

Thanks for contributing!
