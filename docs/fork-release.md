# Paseo fork releases

Only cut a release after it has been approved. Push a protected tag
`fork-android-v<version>-r<build>` on a commit already on `frdminc/paseo`'s `main`.
The historical name is kept for Obtainium; by default it publishes a complete GitHub
fork release, not an Android-only release. Never push plain `v*` or `desktop-v*` tags
for the fork: those target upstream workflows. Linux/Forgejo is independent.

Set up before the first tag:

- Protect `main` and `fork-android-v*` tags with repository rulesets that restrict
  who can create release tags and bar retagging. Both signing jobs require a
  protected tag, and the source must already be on `main`.
- Keep the tag-only `android-release` environment with a required reviewer and
  the existing escrowed Android signing key/certificate pin.
- Create a tag-only `macos-fork-release` environment with a required reviewer.
  Store the base64 self-signed PKCS#12 (`openssl -legacy` PBE for macOS
  `security import`) as `MACOS_FORK_SELFSIGN_CERTIFICATE` and its password as
  `MACOS_FORK_SELFSIGN_CERTIFICATE_PASSWORD` in that environment. Keep both
  names exclusive to the environment. No Apple ID, Developer ID, App Store
  Connect API key, or `MACOS_FORK_TEAM_ID` variable is required. Require
  approval for the exact tagged commit before granting credentials.
- Verify app trust and upgrade behavior before changing the signing identity.

The canonical release contains the production-signed Android APK, an Apple Silicon
(macOS 13+) ZIP, `SHA256SUMS`, and `fork-release-manifest.json`. The Mac ZIP is
self-signed (`CN=Paseo Fork Self-Signed Code Signing (frdminc)`, SHA-256
`B5:3E:57:77:2E:74:ED:9B:7F:5D:EA:0A:EC:6B:95:BB:35:10:6F:3C:FC:B3:CD:15:F8:B0:00:5D:0F:C0:5E:DA`)
with Hardened Runtime enabled and `notarize: false`. Because self-signed
certificates carry no Apple Team ID (`TeamIdentifier=not set`), macOS Library
Validation under SIP rejects even same-cert frameworks unless disabled, so the
self-signed fork build uses `packages/desktop/build/entitlements.mac.selfsign*.plist`
(adding `com.apple.security.cs.disable-library-validation` while keeping
`allow-unsigned-executable-memory` scoped to `Helper (Plugin).app` and upstream
Apple-signed entitlement plists untouched). CI imports the `.p12` into a
disposable keychain, pins the imported certificate's SHA-256 and CN, cleans up
the keychain on exit, and verifies architecture, bundle identity, version,
`codesign --verify --deep --strict`, Hardened Runtime, extracted leaf
certificate SHA-256, regular `disable-app-updates` marker, absence of
`app-update.yml`, and packaged launch (`--allow-self-signed`). Both installers
must match the protected tag, commit and current run attempt. The finalizer
verifies bytes in the draft, checks the tag before publishing, and verifies the
public downloads. Beta tags publish as prereleases. By default the Mac build
must pass before either installer publishes.

For self-use, verify `SHA256SUMS` before extracting the ZIP and check the app's
signature (`codesign --verify --deep --strict`) and leaf certificate SHA-256
fingerprint before opening it. Gatekeeper blocks quarantined launches of this
self-signed, unnotarized app. After verifying the download, clear the quarantine
extended attribute (`xattr -dr com.apple.quarantine /Applications/Paseo.app`) or
trust the certificate per host before opening. Install future fork updates
manually.

For an Android-only release, set the repository variable `FORK_RELEASE_MACOS=skip`
before pushing the release tag. The workflow skips the macOS build and publishes
the signed APK, `SHA256SUMS` and `fork-release-manifest.json` as its three assets. The
Android signing, signer pin, reviewer gate and tag checks still apply.

Delete `FORK_RELEASE_MACOS` after verifying the release so the next tag builds both
installers. An empty value or `required` also requires macOS. Any other value fails
the run. If you change the variable for an existing run, re-run **all jobs**.

If a run fails, inspect the reason. Don't promote a partial draft manually.
If a draft was created, inspect and explicitly remove that incomplete **draft**
before trying again, leaving the existing tag in place. Do not delete or replace
a published release. Re-run **all jobs**, not only failed jobs, so both installer
receipts belong to the same run attempt.

The manual Android proof and branch-specific Mac proof workflows still only
produce short-lived CI artifacts, not release assets. Intel Macs and DMGs are not
currently part of this fork release contract.
