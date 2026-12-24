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

# Verify an existing release candidate

Verify the supplied candidate and return results to the release manager. Preserve the original artifacts and use a scratch directory outside the checkout for extraction and builds.

## Inputs and scope

Use the supplied repository root, `VERSION`, `RC_TAG`, `RELEASE_COMMIT`, ATR URL and revision, compose run and attempt, archive and SBOM paths with their signatures and checksums, expected signing fingerprints and their provenance, and requested verification scope.

Obtain signing fingerprints from trusted project key records and import verification keys into a temporary GPG home. Report any missing inputs or incomplete checks.

## Verify identity and source contents

1. Record the resolved commit, ATR revision, and artifact paths. Check the RC tag's commit and signature against `RELEASE_COMMIT` and the release manager's personal signing-key fingerprint recorded in the issue.
2. For both `apache-asyncband-${VERSION}-src.tar.gz` and its `.cdx.json` SBOM, verify the SHA-512 against the corresponding `.sha512` and the compose summary. Verify each detached signature against the automated project key, recording the primary fingerprint when a signing subkey is used. Check the Git tag signer separately.
3. Inspect the archive member list before extracting. Check the expected `apache-asyncband-${VERSION}-src/` root, reject paths that escape the extraction directory, and inspect symlinks without following them outside the extracted tree.
4. Compare the archived source inventory, file contents, executable bits, and symlink targets with `git archive` of the resolved candidate commit, using a separate temporary extraction. Report missing, added, or changed entries with concrete paths. Check the package version in the extracted manifest against `VERSION`.

For example, use `git -C "${REPO_ROOT}" rev-parse "${RC_TAG}^{commit}"` to resolve a candidate and `git -C "${REPO_ROOT}" verify-tag "${RC_TAG}"` to inspect its signature. Run `shasum -a 512 --check` from the artifact directory and `gpg --verify` with each signature and its explicit artifact path. Inspect checksum filenames before using each checksum file so it checks the intended artifact.

## Verify the SBOM and reproduce both signed files

Check that ATR associates the CycloneDX JSON with the archive. Confirm that its root is `pkg:cargo/asyncband@${VERSION}`, its VCS reference identifies `RELEASE_COMMIT`, and its dependencies match the library's normal and build dependencies across all features and targets. Check registry versions and hashes against the archived `Cargo.lock`. Dev-dependencies and unrelated workspace members are outside this inventory. Review incorporated source separately against `LICENSE` and `NOTICE` during `license-audit`.

On trusted hardware outside GitHub Actions, reproduce both files in Linux using `.github/workflows/release-compose.yml` from `RELEASE_COMMIT`. Record both rebuilt SHA-512 digests once per candidate for [ASF automated signing](https://infra.apache.org/release-signing.html#automated-release-signing).

From a clean checkout of `RELEASE_COMMIT`, prepare a separate rebuild directory and set the variables used by the workflow.

```shell
commit="${RELEASE_COMMIT}"
source="apache-asyncband-${VERSION}-src"
export GITHUB_WORKSPACE="$PWD" SOURCE_COMMIT="${commit}" ARCHIVE="${source}.tar.gz" LC_ALL=C
RUNNER_TEMP="$(mktemp -d)"
export RUNNER_TEMP GITHUB_STEP_SUMMARY="${RUNNER_TEMP}/summary"
mkdir "${RUNNER_TEMP}/source"
```

1. Use the workflow's `git archive` and `gzip` commands to rebuild `${RUNNER_TEMP}/source/${ARCHIVE}`. Compare it byte for byte with the ATR archive. When diagnosing a mismatch, compare source contents separately from archive headers and compression.
2. Use the workflow's pinned `cargo-cyclonedx` and the Cargo and jq versions recorded in the compose log. Run the shell block from `Generate the Cargo dependency SBOM` in the same checkout. Compare `${RUNNER_TEMP}/source/${ARCHIVE}.cdx.json` byte for byte with the ATR SBOM. Report any mismatch before voting.

## Verify the build and Cargo package

Run these checks when the caller requests build and packaging verification. Read `cargo x --help` and the relevant subcommand help in the extracted source first. The archive test uses Cargo's `--locked` mode to check the shipped lockfile; `cargo x test` does not expose that option.

```shell
cd "${EXTRACTED_SOURCE}"
cargo test --workspace --all-features --locked
cargo publish --package asyncband --locked --dry-run
```

Use the resulting `target/package/asyncband-${VERSION}.crate` for packaging verification and license review. Check its name, version, source contents, and provenance metadata where present. When comparing a separately supplied package, account for Cargo-generated manifests and metadata that depend on whether a Git checkout is available.

Keep the original archive inventory for license review; build outputs belong only to the verification workspace.

## Return the result

Return the checked candidate and ATR revision, signer fingerprints, signature/checksum results, source differences, SBOM findings, both independent rebuild checksums, build/package results, and any incomplete checks. Provide the extracted source and package paths for `license-audit` and retain them until that review is complete.
