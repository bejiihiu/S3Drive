## Summary

<!-- What does this PR change, and why? Link the issue it fixes if there is one:
Fixes #123 -->

## Changes

<!-- Bullet list of the meaningful changes. -->

## Checklist

- [ ] `cargo fmt --check` passes
- [ ] `cargo clippy --workspace --all-targets -- -D warnings` passes
- [ ] `cargo test --workspace` passes
- [ ] `RUSTDOCFLAGS='-D warnings' cargo doc --workspace --no-deps` passes
- [ ] If the chunk engine, the pool catalog or the choosers changed: the bench
      smoke passes (`cargo bench -p s3drive-bench --bench chunks --bench
      catalog --bench capacity --bench placement -- --test`)
- [ ] Breaking changes are called out in `CHANGELOG.md`, with the migration
      steps where they apply (for example `s3drive pool migrate`)
- [ ] Documentation updated if behavior or the CLI surface changed
- [ ] Commit messages follow Conventional Commits (subject ≤ 50 chars)
- [ ] No secrets, tokens or credentials in the diff or logs

## Testing

<!-- How did you verify this? Which tests cover it? If you could not test
something, say so explicitly. -->

## Notes for reviewers

<!-- Anything non-obvious: design tradeoffs, follow-up work, areas you are
unsure about. -->
