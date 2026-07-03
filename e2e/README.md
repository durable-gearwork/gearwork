# Gearwork end-to-end tests

Ruby/Minitest suite that drives the real `gearwork` binary over HTTP. No Rust
library code is imported — every test talks to the server the same way an
external client would.

## Prerequisites

- Ruby 3.x
- `bundler` (`gem install bundler`)
- A built debug binary: `cargo build` from the workspace root

## Running

```sh
cd e2e
bundle install
bundle exec ruby -Itest test/**/*_test.rb
```

Run a single file:

```sh
bundle exec ruby -Itest test/lifecycle_test.rb
```

## Structure

| File | What it covers |
|------|----------------|
| `test/support/server.rb` | Binary lifecycle helpers (spawn, kill, HTTP wrappers) |
| `test/lifecycle_test.rb` | Healthz, submit, list, filter executions |
| `test/named_workflow_test.rb` | `defworkflow`, named runs, argument binding |
| `test/concurrency_test.rb` | Multiple workflows running simultaneously |
| `test/cancellation_test.rb` | Cancel running and finished executions |
| `test/batch_test.rb` | Batch launch, status counts, results |
| `test/cron_test.rb` | Cron CRUD and manual trigger |
| `test/auth_test.rb` | Bearer-token guarding |
| `test/recovery_test.rb` | Crash-and-resume after SIGKILL |

Each test class starts its own server instance on a free port, so tests are
fully isolated and can run in any order.
