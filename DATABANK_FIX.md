# Databank Branch: S3 Client Reuse

## Purpose

The `databank` branch addresses throttling encountered during large multipart
file uploads. The `master` branch creates a new S3 client each time
`s3_client` is called; repeated operations can create too many clients.
The `databank` branch creates one S3 client per root at initialization and
reuses it for subsequent operations.

This changes client lifetime, not the storage configuration format or the
`ReadIO` implementation. Test applications that change client configuration
after root initialization or substitute clients in tests: on `databank`,
changing configuration does not automatically recreate the existing client.

## Dependency Compatibility

Both `master` and `databank` include `IO::Like` as a module. They require the
module-based `io-like` 0.3.x API; `io-like` 0.4 makes `IO::Like` a class and
raises `TypeError` when the gem loads. The gemspec currently does not enforce
this constraint on `master`; version 0.6.7 on `databank` enforces
`io-like ~> 0.3.1`. Applications can select the updated version with:

```ruby
gem "medusa_storage", "~> 0.6.7", git: "https://github.com/medusa-project/medusa_storage.git", branch: "databank"
```

The gemspec declares Ruby 2.5 or later; this is not a guarantee that every
combination of Ruby and resolved dependency versions has been tested. The gem
does not depend on Rails, so applications should test their own Ruby, Rails,
AWS SDK, and storage configurations.

## Version Identification

The `databank` branch now identifies the gem as version 0.6.7, distinguishing
the S3 client-reuse implementation from `master` version 0.6.6. This patch
version also constrains `io-like` to its compatible API; increasing the version
alone would not prevent an incompatible dependency from being selected.

Earlier revisions of `databank` also reported version 0.6.6. Check both the
version and Git revision in `Gemfile.lock` when identifying deployed code.

## Deployment and Testing

After selecting a branch and constraining `io-like`, update the application's
bundle and run its storage tests. Include the application's multipart upload
and copy paths, S3-backed reads and seeks, and any client configuration or
substitution behavior it relies on. Validate against the deployed Ruby version,
operating system, and S3 service or compatible endpoint.

An application using the `databank` branch can update its lockfile with:

```sh
bundle update medusa_storage io-like
```

Complete deployment using the application's normal process and monitor
multipart uploads for throttling.

Both branches retain the documented JRuby caveat for large streaming uploads.
See the [README](README.md#limitations); neither this change nor the gemspec
establishes a current cross-platform support matrix.

## Next Steps

1. Validate version 0.6.7 across the storage-integrated projects, including
   multipart uploads, client reuse, and each project's supported runtime and
   storage configuration.
2. Create `main` and `stable` branches from the validated `databank` revision.
   Use `main` for ongoing development and `stable` for validated deployment
   revisions. Record releases with version tags.
3. Migrate each consuming project to `main`, update and commit its lockfile,
   and verify the resolved version and revision. Deploy and monitor for
   throttling before marking that project migrated.
4. Once all projects use `main`, deprecate `master` with a clear migration
   notice. Remove it only after confirming that no remaining deployment,
   automation, or external consumer references it; otherwise retain it as a
   deprecated compatibility reference.

These are planned actions; the version update does not create, remove, or
change the default branch.
