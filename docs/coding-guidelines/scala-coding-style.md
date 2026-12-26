Scala Coding Style
===============

Follow the official [Scala style guide](https://docs.scala-lang.org/style/).
[Install the Scalafmt CLI](https://scalameta.org/scalafmt/docs/installation.html)
and make sure `scalafmt` is on your `PATH`. Use the version pinned in
[/dev/.scalafmt.conf](/dev/.scalafmt.conf).

Run these commands from the repository root. File arguments are relative to
that directory.

```bash
# Check formatting without writing files
./dev/scalafmt --test

# Format the Scala files in one module
./dev/scalafmt src/scala/microsoft-spark-3-5

# Format all tracked Scala files, including benchmarks
./dev/scalafmt
```

The script passes arguments through to Scalafmt and returns its exit status.
Use `--test` with a path to check just that file or directory.
