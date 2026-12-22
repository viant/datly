# Release branches and module identity

Datly platform v1 uses `main` for development and `v1.x.y` tags for releases.
Legacy v0 maintenance stays on `master`. The [v0.40.0 release](https://github.com/viant/datly/releases/tag/v0.40.0)
records the legacy tip at the transition. Preserve published tags and keep the
two histories separate.

Both lines use `github.com/viant/datly`. Pin a released version for reproducible
builds. Go resolves `@v1` as a semantic version prefix. Use `@main` to resolve the
development branch or specify a commit for an exact development revision.

To migrate an existing local checkout tracking the former `v1` branch, first
check for unpublished changes and an existing local `main`. With `v1` checked
out and no local `main`, run the following commands.

```sh
git fetch origin main
git branch -m main
git branch --set-upstream-to=origin/main main
git remote set-head origin -a
```

## Publication order

1. Verify the platform SDK on the `viant/xdatly` repository’s `main` branch.
   Run its full tests and dependency-boundary check before publishing SDK changes.
   The SDK module `github.com/viant/xdatly` must remain independent of Datly.
2. Pin the published SDK version in Datly and verify the resolved dependencies.
3. Run the [regression and generated-component checks](CONTRIBUTING.md) on the
   intended Datly revision. Review public API compatibility with the last release.
4. Publish the verified revision on `main`. Create a new release tag only after
   the release checks pass. Changing the default branch does not publish a release.

## Native report time input compatibility

Unformatted source `time.Time` query/form filters exposed in a cube JSON body
now require RFC 3339 values, matching their source conversion contract. A client
that previously sent a date-only value to an unformatted cube filter must send
a timestamp or use an explicitly authored date format. Malformed values return
an input error rather than disappearing from the filter. Explicit layouts and
codecs retain their contracts; linked typed `*time.Time` shapes are supported.
A linked `*any` field is not a substitute for an unformatted time source and is
rejected during report compilation. Existing explicitly formatted `*any`
filter fixtures remain covered separately.
