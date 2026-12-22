# Upgrade preflight rules

Keep rule and index validation in this package. Both the CLI and the
umbrella release tool use it. Keep cluster access and archive handling in
the callers. Test file and in-memory inputs with the same rules.

Run from the repository root:

```sh
go test -C src/libraries/go/preflightrules ./...
go vet -C src/libraries/go/preflightrules ./...
bazel test //src/libraries/go/preflightrules/...
```
