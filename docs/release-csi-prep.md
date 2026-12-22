# CSI release preparation (v0.1.1 candidate)

This change prepares one GitHub tag-triggered `v*` release workflow path. It stages the existing host assets plus `volctl-csi-linux-amd64`, writes one fresh `SHA256SUMS` covering all staged assets, and creates one release. GHCR publication is a distinct manual-dispatch path, conditional on `publish_ghcr=true` and the exact reviewed ref `refs/tags/v0.1.1`; a tag push cannot publish GHCR, and a dispatch cannot run the release job. This draft does not create a tag, release, registry package, or publish anything. The intended sequence, if separately authorized, is first land the workflow on main, then create the v0.1.1 tag using `git release-tag`, inspect the release and checksum assets, and only then dispatch GHCR on that exact tag with the opt-in input.

## Verified inputs

- Canonical remote: `https://github.com/daniel-sullivan/volctl.git`. The existing `release.yml` is GitHub Actions-specific and uses `gh release`; Forgejo `origin` conventions do not apply to this workflow.
- Remote main is `3b6e73f8f16d572429b0b422c6de2d75a9cce47b`; remote tags currently include `v0.1.0` and no `v0.1.1`. The public v0.1.0 host-script release path remains unchanged.
- Existing stock artifact workflow run `50924552547` succeeded on source workflow head `176eb9c7e7f0e4bf664ad72302a377828ad67377` (job `build`, 2026-12-22 JST). Its retained binary SHA-256 is `133ddce9c5cd3f3519be3af9240f2e98a9e16e0ff4956cfb659cb411babd5d5a`; the OCI archive SHA-256 is `d6314a6e131be4bb44c3ba3115883f3a779cdb1fcf32d2a3b4e2ae54fc401d95`; its manifest digest is `sha256:35e9960e2a2f46243bf0b072c2072c71bc5b2bbbc88e8408042ec9b72578c59a`. These are evidence for that build only, not checksums promised for a future release.
- The candidate release build intentionally uses the same binary build flags as `csi/Dockerfile`, including release version injection. The retained artifact reports a different Go build command/metadata, so byte-for-byte checksum reproducibility between that run and this release build is not established. The combined `SHA256SUMS` will record actual future release assets and will not overwrite the existing host-script checksum manifest via a second upload.
- A local Linux/amd64 `v0.1.1` candidate build with Go `1.26.6` completed successfully; its SHA-256 was `4db90f02af118edaa5bf94a3ebe60dba913340bcf3d268c1d2e7295de11eda2f`. This is a check of the release build command, not a claim that GitHub's runner will emit identical bytes.
- The OCI destination is exact, but package existence and public visibility have not been verified. GitHub documents that a newly published package scoped to a personal account defaults to private: https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility. Only the opt-in GHCR job requests `packages: write`; this permits publishing but does not make the package public. A package owner/admin (the `daniel-sullivan` personal-account owner or an authorized package admin) must separately change visibility on the package page under Settings → Change visibility; GitHub's documented REST endpoint also supports visibility updates (`PATCH /user/packages/{package_type}/{package_name}/visibility`): https://docs.github.com/en/rest/packages/packages?apiVersion=2022-11-28#update-package-visibility-for-a-user-package. No token was minted and no visibility change was attempted. After an authorized public-visibility change, verify anonymously with `docker buildx imagetools inspect ghcr.io/daniel-sullivan/volctl-csi:v0.1.1` and record the returned manifest digest; no authentication should be supplied to that verification.

## Upstream workflow references

- GitHub CLI `gh release upload`: https://cli.github.com/manual/gh_release_upload
- GitHub Container Registry publishing: https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry
- Docker's maintained build-push action: https://github.com/docker/build-push-action
- Docker's maintained login action: https://github.com/docker/login-action
- Go cross compilation: https://go.dev/doc/install/source#environment

The existing release asset upload uses the preinstalled GitHub CLI. OCI publication uses the established Docker login/build-push actions; no bespoke registry implementation is introduced.
