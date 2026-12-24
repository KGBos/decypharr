# Liteflix releases

Releases are named `v<upstream version>-liteflix.<number>`, for example `v2.7.2-liteflix.1.4`: our release 1.4, built on upstream 2.7.2.

Merging a change does not release it. Several merges go out together when the number is bumped:

1. Agree on the bump with Leon.
   - **0.1** (1.4 to 1.5): fixes and small improvements. After 1.9 comes 1.10.
   - **1.0** (1.4 to 2.0): a big change, such as a new upstream version or something that needs care when it is installed.
2. Open a PR that puts the new number in `VERSION` and adds a `## <number>` section to `CHANGELOG.md` saying what changed in plain English.
3. Merging that PR builds the binaries, tags the commit and publishes the release with those notes.

Never reuse a number: the release fails if its tag exists on another commit. Publishing does not change the server. That is a separate pin change in KGBos/liteflix.

Releases before 1.0 are named `v2.7.2-liteflix.<build time>.<commit>`.
