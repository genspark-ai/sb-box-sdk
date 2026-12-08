# End-to-end suite (Python)

A pytest suite that runs the Python SDK against a real SB-Box environment: every endpoint of
[`API.md`](../../API.md) that the SDK exposes, through the SDK's public API. It is separate from
the offline suite in [`../tests`](../tests), which needs no network and is what `pytest` runs by
default.

## Run it

```bash
cd python
pip install -e '.[dev]'

export SBBOX_API_KEY=gsk-…                 # your own account pays for the run
# export SBBOX_BASE_URL=https://…/api/sb-box/v1   # only for another environment

pytest e2e                    # everything
pytest e2e -m "not slow"      # without the template builds and migrate
pytest e2e -k e2e_files       # one area (see the table below for the names)
pytest e2e/test_e2e_exec.py::test_exec_timeout      # one test; every test can run alone
```

Without credentials every test is skipped with one message. In a GitHub Actions job with
`permissions: id-token: write`, set `SBBOX_OIDC_AUDIENCE` (the audience of a trust rule of the
account) instead of a key: the client is then built with `sbbox.Client.from_oidc(...)`, as in
[`.github/workflows/e2e-full.yml`](../../.github/workflows/e2e-full.yml), which runs the suite
daily on `main`.

| Variable | Meaning | Default |
|---|---|---|
| `SBBOX_API_KEY` (or `GSK_API_KEY`) | API key of the account the run uses | — |
| `SBBOX_BASE_URL` | API base URL | production |
| `SBBOX_OIDC_AUDIENCE` | keyless run in GitHub Actions; takes precedence over a key | — |
| `SBBOX_E2E_IMAGE` | public image the suite builds its templates from | `ubuntu:24.04` |
| `SBBOX_E2E_BUILD_TIMEOUT` | budget of one template build, seconds | `900` |
| `SBBOX_E2E_LARGE_MB` | size of the large file round trip, MiB | `16` |
| `SBBOX_E2E_GRANTEE_ID` | user id of a second account, to test sharing strictly | — |

The suite is linted and type-checked in CI (`ruff`, `mypy --strict sbbox examples e2e`), so a
change of the SDK's surface that breaks a test is seen in the pull request, before the daily run.

## What it creates, and how it cleans up

- **Sandboxes** from the public `base` image (and a few from the templates it builds). Each
  carries `metadata.purpose = "sdk-e2e"`, `metadata.e2e_run = <id of the run>` and the name of
  the test. Each is created with a 30-minute lifetime and `on_timeout="kill"`, so even a run
  that is cut off leaves nothing behind for long.
- **Templates** named `sdk-e2e-<id of the run>-<suffix>`, built from a public image, private to
  the account.
- Every fixture kills / deletes what it made, also when the test fails. Tests that only run
  commands or move files share one sandbox per module; tests that change a sandbox's lifecycle
  get their own. A handful of sandboxes exist at any moment.
- **At the start** the run removes the suite's own leftovers older than one hour: sandboxes
  whose metadata carries the suite's marker, and templates the account owns whose name starts
  with `sdk-e2e-`. Nothing else in the account is read beyond its listing, and nothing else is
  ever changed.
- **At the end** the run checks that nothing it made is left — by id, and by looking for its run
  id on anything it lost track of. Leftovers are removed and reported as an error.
- When the account is at its sandbox or build limit, the tests that need another one are
  skipped with the limit in the reason.
- **Nothing private is printed.** The log of a run and its JUnit file can be public. API keys,
  the account's id (a record carries it in `metadata`) and access tokens are taken out of every
  failure message, skip reason and captured output before they are written; sandbox and template
  ids stay.

A full run makes about 35 sandboxes, most of them for seconds, and 3 template builds (one of
them from an image that does not exist, to see a build fail), and moves about 50 MB of file
data. Expect 15 to 25 minutes for a full run and about 10 without the tests marked `slow`
(template builds, migrate): `-m "not slow"`. Every wait has a deadline.

## Coverage

`-k` takes the name in the first column.

| Area (`-k`) | Endpoint in `API.md` | Tests |
|---|---|---|
| `e2e_account` | `GET /regions` | `test_regions` |
| | `GET /limits` | `test_limits`; `test_limits_count_a_running_sandbox` (in `e2e_lifecycle`) |
| | `GET /usage` | `test_usage_default_window`, `test_usage_days`, `test_usage_days_out_of_range` |
| `e2e_lifecycle` | `POST /sandboxes` | `test_create_with_options` (region, metadata, timeout, `on_timeout`, env), `test_create_without_timeout_has_no_deadline`, `test_create_in_another_region`, `test_create_from_template_id`, `test_timeout_kills_the_sandbox`, `test_timeout_freezes_the_sandbox` |
| | `GET /sandboxes` | `test_list_and_state_filter` |
| | `GET /sandboxes/shared` | `test_shared_sandboxes` |
| | `GET /sandboxes/{id}` | `test_get_and_connect`, `test_refresh` |
| | `DELETE /sandboxes/{id}` | `test_kill`, `test_context_manager_kills` |
| | `POST …/freeze` | `test_freeze_and_resume_keep_memory_and_disk`, `test_freeze_without_wait_and_wake_on_use`, `test_lifecycle_by_id_is_idempotent` |
| | `POST …/resume` | the same |
| | `POST …/rollback` | `test_rollback_to_a_listed_version` (newest save point, an earlier one, and 409 `ConflictError` while running), `test_rollback_to_the_starting_state_and_to_an_unknown_version` (404) |
| | `POST …/clone` | `test_clone` |
| | `POST …/timeout` | `test_set_timeout_extends_shortens_and_clears` |
| | `POST …/reset` | `test_reset_reboots_and_keeps_the_disk` |
| | `GET …/metrics` | `test_metrics` |
| `e2e_resources` | `PATCH …/resources` | `test_grow_disk`, `test_grow_disk_later_by_id`, `test_grow_disk_to_the_current_size_changes_nothing`, `test_grow_disk_cannot_shrink` (400), `test_grow_disk_beyond_the_plan` (`LimitError`) |
| `e2e_migrate` | `POST …/migrate` | `test_migrate_keeps_the_disk` (slow), `test_migrate_to_the_same_template_is_refused` (400), `test_migrate_to_an_unknown_template` |
| `e2e_exec` | `POST …/exec` | `test_exec_shell_string`, `…_argv_is_not_interpreted`, `…_env`, `…_cwd`, `…_user`, `…_non_zero_exit_is_data`, `…_large_output`, `test_exec_timeout` (`CommandTimeoutError`) |
| | `POST …/sse/exec` | `test_exec_stream_events`, `…_options`, `…_arrives_in_order`, `test_exec_with_callbacks`, `test_exec_with_callbacks_timeout` |
| `e2e_run_code` | `POST …/run-code` | `test_run_code_result`, `…_stdout_and_stderr`, `…_keeps_state`, `…_error_is_data`, `…_env`, `…_sees_the_sandbox`, `test_run_code_without_an_interpreter` (slow; `InterpreterUnavailableError` / `InterpreterStartFailedError`) |
| `e2e_commands` | `POST …/commands/start` | `test_start_list_wait`, `test_start_options` |
| | `GET …/commands` | `test_start_list_wait` |
| | `POST …/commands/{execId}/input` | `test_input_and_connect`, `test_start_list_wait` |
| | `POST …/commands/{execId}/close` | `test_send_stdin_by_pid_and_close`, `test_start_options` |
| | `POST …/commands/{execId}/wait` | every test of the module |
| | `GET …/commands/{execId}/connect` | `test_input_and_connect`, `test_detach_and_reattach_from_seq`, `test_connect_to_a_finished_command_ends`, `test_result_follows_to_the_end` (`BackgroundCommand.result()`) |
| | `POST …/commands/kill` | `test_kill`, `test_kill_by_pid_with_a_signal` |
| | `POST …/commands/send-stdin` | `test_send_stdin_by_pid_and_close` |
| `e2e_files` | `POST …/files/stream` | `test_write_and_read_text`, `…_bytes`, `test_write_an_empty_file`, `test_streamed_upload_and_download`, `test_streamed_upload_with_a_declared_size`, `test_large_file_round_trip`, `test_write_many`, `test_other_user` |
| | `GET …/files/stream` | the same, `test_read_a_missing_file` (404), `test_read_a_directory` (400), `test_other_user`, `test_other_user_unreadable_file` (refused: 403 or 404) |
| | `GET …/files/list` | `test_list`, `test_list_a_missing_directory_is_empty`, `test_other_user` |
| `e2e_pty` | `POST …/pty`, `…/input`, `…/resize`, `GET …/connect` | `test_pty_input_resize_exit`, `test_pty_command_cwd_env` |
| | `POST …/pty/{execId}/kill` | `test_pty_kill` |
| `e2e_templates` | `GET /templates` | `test_list`, `test_build_reaches_ready` |
| | `GET /templates/shared` | `test_shared` |
| | `GET /templates/{id}` | `test_get_a_ready_template`, `test_get_and_delete_an_unknown_template` |
| | `POST /templates/build` | `test_build_reaches_ready` (slow), `test_create_a_sandbox_from_the_built_template` (slow), `test_create_a_sandbox_by_template_name` (slow), `test_build_beyond_the_plan` (`LimitError`), `test_failed_build_raises_and_can_be_deleted` (slow; `TemplateBuildError`) |
| | `DELETE /templates/{id}` | `test_delete_template` (slow), `test_failed_build_raises_and_can_be_deleted` |
| `e2e_grants` | `PUT / GET / DELETE /sandboxes/{id}/grants[/{userId}]` | `test_sandbox_grants`, `test_sandbox_grants_by_id`, `test_grants_of_an_unknown_sandbox` |
| | `PUT / GET / DELETE /templates/{id}/grants[/{userId}]` | `test_template_grants` (slow), `test_grants_of_an_unknown_template` |
| `e2e_errors` | error classes | `test_unknown_sandbox_is_not_found` (every lifecycle call), `test_killed_sandbox_is_not_found_like_an_unknown_one`, `test_invalid_key_is_an_authentication_error`, `test_create_from_an_unknown_template`; a state conflict (409 `ConflictError`) is part of `test_rollback_to_a_listed_version` in `e2e_lifecycle` |
| `e2e_keyless` | `POST {origin}/api/oidc/exchange` | `test_client_works_without_any_key`, `test_exchange_once` (both only under OIDC), `test_exchange_refuses_what_is_not_a_token` |
| `e2e_async` | `AsyncClient` on the core path | `test_async_core_path` (create, get, list, exec, stream, files, code, background command, freeze, resume, kill) |

## Not covered here, and why

| What | Why | Where it is tested |
|---|---|---|
| `GET …/ws/pty` (WebSocket terminal) | not part of the Python SDK (the TypeScript, Go and Rust packages have it) | — |
| `InsufficientCreditsError` (402) | needs an account without credits | offline suite |
| `PlanRequiredError` (403) | needs an account whose plan does not include SB-Box | offline suite |
| `DiskLostError` (410) | the disk of a sandbox cannot be lost on request | offline suite |
| `MemoryExpiredError` (428) | a frozen memory image cannot be made to expire on request | offline suite |
| Key renewal of a keyless client, `401` → one more exchange | needs a key to run out during the run | offline suite |
| A key used outside what its trust rule grants | the SDK has no call that would be outside it | — |
| `RegionRetiredError`, `ClientDisconnectedError`, `ServerError`, the retry policy, `Retry-After`, `ResultUnknownError`, `PoolTimeoutError`, `IncompleteWriteError` | need a failing server or a broken connection | offline suite |
| `run_code`: `context_id`, other languages, image results; `build`: `dockerfile=`, `start_cmd`, `ready_cmd`, `log_paths`; `create`: `network=` | `API.md` names the fields but not behaviour a test could assert | — |
| Sharing with a real second account | needs `SBBOX_E2E_GRANTEE_ID`; without it a made-up user id is used and a refusal skips the test | — |

## What the suite relies on beyond `API.md`

Where the contract is silent the tests take the behaviour below for granted. When one of them
fails, check the item first — the test may be the one that is wrong.

- `clone()` of a sandbox that was frozen once starts from its newest save point, with its own
  disk. A rolled-back sandbox comes back `running` (one that comes back `frozen` is resumed).
- `reset` and `migrate` keep files under `/var/tmp` and boot the machine anew; `freeze` /
  `resume` do not reboot it (`/proc/sys/kernel/random/boot_id`).
- A sandbox past its `timeout` is killed or frozen (per `on_timeout`) within three minutes.
- `user="root"` is accepted by `exec` and the file calls; the default user of `exec` can be
  named in `user=`. A file that user may not read is refused with 403, or with 404 when it
  cannot be seen at all.
- `wait` answers the exit code of a command that has just exited; `connect(from_seq=n)` does
  not replay output up to `n`; a command killed with signal 9 has a non-zero exit code.
- A terminal's `exit` event carries the shell's exit code; `kill` ends its stream with `exit`.
- A disk size above the plan's `maxDiskGB`, and a build with more CPUs than `maxCpu`, are
  refused with `sb_box_spec_limit` (409); `apply="later"` answers `applied: recorded`.
- A build from an image that does not exist ends in status `error` (or is refused with 400).
- A private template can be named in `create(template=…, region=…)`.
- `run_code(env=…)` is seen by the code of that call.
- Timestamps of records are ISO 8601.
