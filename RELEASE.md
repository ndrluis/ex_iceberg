# How to release

Because we use
[`RustlerPrecompiled`](https://hexdocs.pm/rustler_precompiled/RustlerPrecompiled.html), releasing
is a bit more involved than it would be otherwise.

1. Open a PR with any changes needed for the release.

   Update `@version` in `mix.exs`, the crate version in `native/ex_iceberg/Cargo.toml`
   and `Cargo.lock`, the dependency in `README.md`, and the release notes in `CHANGELOG.md`.

2. Once the PR is merged, cut a GitHub release with information from the changelog and tag the
   commit with the version number (format: `vx.x.x`).
3. Wait for every target in the "Precomp NIFs" GitHub Action to finish. Verify that
   all nine archives are attached to the release.
4. From a clean checkout of the release tag, generate `checksum-Elixir.ExIceberg.Nif.exs`
   from the published archives. Do not skip unavailable targets.

   ```bash
   mix deps.get
   EX_ICEBERG_BUILD=true mix rustler_precompiled.download ExIceberg.Nif --all --print
   ```

5. Compare the SHA-256 hashes with the release assets and paste them into the GitHub
   release description. Test the precompiled path without `EX_ICEBERG_BUILD` set:

   ```bash
   mix compile --force --warnings-as-errors
   mix test
   mix hex.build
   mix hex.publish --dry-run
   ```

6. Confirm the package includes the checksum file, the Rust sources and lockfile,
   and no local binaries. Run `mix hex.publish` and confirm the package and docs.
7. Bump `@version` in `mix.exs` to the next development version (e.g., `0.4.1-dev`).

## Additional Notes

### Supported Platforms

The precompiled NIFs are built for the following platforms:

- **macOS**: `aarch64-apple-darwin` (Apple Silicon), `x86_64-apple-darwin` (Intel)
- **Linux**: `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-gnu`, `aarch64-unknown-linux-musl`, `arm-unknown-linux-gnueabihf`
- **Windows**: `x86_64-pc-windows-msvc`, `x86_64-pc-windows-gnu`

### NIF Versions

We support NIF versions: `2.15`

### Troubleshooting

If the GitHub Action fails:
1. Check the logs in the Actions tab
2. Ensure all Rust dependencies support cross-compilation
3. Verify the `Cargo.toml` has the `rustler_precompiled` feature flag

If checksums don't match:
1. Clear local cache: `rm -rf ~/.cache/rustler_precompiled`
2. Re-download: `EX_ICEBERG_BUILD=true mix rustler_precompiled.download ExIceberg.Nif --all --print`
3. Verify the release artifacts on GitHub

### Development Builds

For development or testing, you can force local compilation:

    EX_ICEBERG_BUILD=true mix compile --force

This bypasses the precompiled binary download and compiles from source.
