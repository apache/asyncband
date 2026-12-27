---
name: release
description: Run or resume an Apache Asyncband release, from its tracking issue and frozen source through RC composition, ATR voting, publication, and follow-up; also verify an existing candidate.
---

<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Release Apache Asyncband

Use the release tracking issue to coordinate the release. The normal path assumes that signing, GitHub environments, ATR, and crates.io Trusted Publishing are already configured: GitHub builds and stages the candidate and, after `release` environment approval, publishes the `X.Y.Z-rc.N` pre-release convenience crate for testing; ATR runs the votes and publishes the approved source; the final Git tag publishes the stable convenience crate.

Follow the steps below for a new release, or resume from the tracking issue and current GitHub/ATR state. For an independent candidate check, use [verification](references/verification.md).

## 1. Choose the version and open the tracking issue

Choose the stable `VERSION` (`X.Y.Z`) from the changes since the previous published release; the semver check below validates compatibility. Record a source cutoff commit and any work deferred to a later release.

Find an existing `Tracking Issue to Release ${VERSION}` before creating one. Otherwise, create it immediately from the [tracking issue template](references/tracking-issue.md). Use it as the release record: link the release PR, checked revisions, workflow runs, candidate, votes, and publication results; update completed items with evidence and keep the next action current.

## 2. Audit first, prepare the version, and freeze the source

Audit the selected checkout with the `license-audit` skill.

Prepare a release PR from the chosen scope: update `asyncband/Cargo.toml` (and the getting-started dependency version in `asyncband/src/lib.rs` when advancing a semver-breaking series), refresh `Cargo.lock` with Cargo, and move the final user-visible changelog entries from `Unreleased` into an undated `v${VERSION}` section, leaving `Unreleased` empty. Include necessary audit corrections; defer unrelated source changes. Respect required CI and merge authorization.

Review the merged PR's tree, including any changes added since the source cutoff, and update affected audit results. Record its merge commit as `RELEASE_COMMIT` in the issue. Use a detached checkout of this frozen snapshot for all remaining checks and tags:

```shell
RELEASE_DIR="$(mktemp -d "${TMPDIR:-/tmp}/asyncband-release.XXXXXX")"
git fetch https://github.com/apache/asyncband.git main
git worktree add --detach "${RELEASE_DIR}/checkout" "${RELEASE_COMMIT}"
cd "${RELEASE_DIR}/checkout"
test -z "$(git status --porcelain)"
```

Keep scratch artifacts outside the repository. If a check requires a correction, prepare a new reviewed commit and replace the recorded snapshot explicitly; recheck the affected results. After an RC tag exists, changed release contents require a new RC number. Never silently move an existing tag or change the files under a vote.

## 3. Check the frozen checkout

Read `cargo x --help` and each relevant subcommand's help, then run:

```shell
cargo x lint
cargo x check
cargo x test --no-capture
RUSTUP_TOOLCHAIN=1.86.0 cargo x test --no-capture
cargo x semver --release-version "${VERSION}"
cargo publish --package asyncband --locked --dry-run
```

Record results against `RELEASE_COMMIT`, including its required CI result. Pass the generated `target/package/asyncband-${VERSION}.crate` to the license review.

For a semver-major release, including a pre-1.0 minor bump, document and review expected API breaks before rerunning `cargo x semver --release-version "${VERSION}" --acknowledge-breaking-changes`. An incompatible patch release needs a corrected version or source before the snapshot can pass.

## 4. Push the RC and verify the ATR candidate

Use the release manager's personal OpenPGP code-signing key. It must be valid for signing, have a user ID containing their `<asf-id>@apache.org` address, and have its public key published in the [KEYS](https://downloads.apache.org/asyncband/KEYS) file. A new release manager appends their exported public key to that file in `https://dist.apache.org/repos/dist/release/asyncband`, keeping every existing key; ATR imports the committee's keys from there. List the matching local keys and set `SIGNING_KEY_FINGERPRINT` to the selected key's primary fingerprint:

```shell
gpg --list-secret-keys --with-fingerprint '<asf-id>@apache.org'
SIGNING_KEY_FINGERPRINT='<primary key fingerprint>'
```

Set `RC` to the next unused positive candidate number. The package version in `RELEASE_COMMIT` and the ATR version remain `${VERSION}`, while the Git tag and the crates.io pre-release package carry the RC suffix:

```shell
RC_TAG="v${VERSION}-rc.${RC}"
test "$(git rev-parse HEAD)" = "${RELEASE_COMMIT}"
test -z "$(git status --porcelain)"
git tag --sign --local-user "${SIGNING_KEY_FINGERPRINT}" "${RC_TAG}" --message "Apache Asyncband ${VERSION} release candidate ${RC}" "${RELEASE_COMMIT}"
git verify-tag "${RC_TAG}"
git push https://github.com/apache/asyncband.git "${RC_TAG}"
```

Follow both workflows for this tag:

- `Release` (`.github/workflows/release.yml`) checks packaging with `${VERSION}-rc.${RC}` in an ephemeral workflow checkout without altering `RELEASE_COMMIT`, then awaits `release` environment approval to publish the pre-release convenience package `asyncband@${VERSION}-rc.${RC}` to crates.io for testing (the source archive on ATR remains the official voted artifact).
- `Compose source release` builds `apache-asyncband-${VERSION}-src.tar.gz` and generates its Cargo dependency SBOM, `apache-asyncband-${VERSION}-src.tar.gz.cdx.json`, from the archive. A `release` environment reviewer listed in `.asf.yaml` approves the signing job (the release manager can do this when listed). The job signs both files with the automated project key and uploads each with its own `.asc` and `.sha512` to ATR project `asyncband`, version `${VERSION}`.

Open the candidate in [ATR](https://releases.apache.org/projects/asyncband), confirm ATR pairs the SBOM with the archive, inspect its checks, and verify `asyncband@${VERSION}-rc.${RC}` on crates.io and docs.rs. Record the URL, ATR revision, workflow runs, and both SHA-512 digests in the issue. Download that revision and complete [verification](references/verification.md) and `license-audit` on the actual distributions before voting. The `release_verifier` and `license_auditor` agents can perform these checks independently; reuse completed checks for the same candidate.

## 5. Vote and publish through ATR

Follow the [ATR operations guide](references/atr.md). In the configured email-vote mode, the normal sequence is:

1. Review the candidate and vote email, then start the PMC vote in ATR.
2. After at least 72 hours and sufficient binding PMC votes, review the tally and resolve the vote as `Passed`. ATR sends the result and moves the release to Finish.
3. In Finish, publish the exact approved revision to ASF distribution, or verify the completed automatic publication if it was enabled. Keep the candidate bytes unchanged.

Record the `[VOTE]` thread and `[RESULT]` message in the tracking issue using their `lists.apache.org` permalinks.

## 6. Publish the crate and close the issue

Once the PMC vote has passed and the source publication is confirmed, create the signed final tag at the approved commit:

```shell
git verify-tag "${RC_TAG}"
test "$(git rev-parse "${RC_TAG}^{commit}")" = "${RELEASE_COMMIT}"
git tag --sign --local-user "${SIGNING_KEY_FINGERPRINT}" "v${VERSION}" --message "Apache Asyncband ${VERSION}" "${RELEASE_COMMIT}"
git push https://github.com/apache/asyncband.git "v${VERSION}"
```

Have a `release` environment reviewer approve the final tag's deployment in `release.yml`, then verify crates.io, docs.rs, and the ASF downloads. Following `AGENTS.md` in `apache/asyncband-site` (including its `preview/<name>` branch naming using only lowercase letters, digits, and hyphens without dots, and `pnpm validate`), update both the Downloads page and the landing-page version references to the new release and publish the site before announcing; the announcement points readers there, and archiving the prior release removes the files that page lists. Use ATR's Announce action after both distributions are available; review the message and recipients and record the announcement. Submit the changelog publication-date PR, confirm any superseded-release archival, and close the tracking issue after its required items are complete. Remove the detached worktree and scratch directory when no longer needed.

## Resume or recover

Use the issue's frozen commit and candidate revision rather than the latest `main`. Reuse an existing tag after checking its signature and target. For uncertain uploads, votes, or publications, inspect ATR and the destination before repeating an action; signing/upload retries can create a new signature and revision. See [ATR recovery](references/atr.md#recover-without-replacing-voted-files). For a failed crates.io run, check whether that version already exists before retrying; a published package is immutable. If a published pre-release candidate has a defect that would harm testers, yank it with `cargo yank --version "${VERSION}-rc.${RC}" asyncband`; never yank a final release merely because a newer release exists.

Consult [infrastructure](references/infrastructure.md) for setup or access failures. Resolve repository paths from the caller's supplied repository root.
