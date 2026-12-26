# Dagster re-execution data provenance: reproduction, patch, regression tests

This repository reproduces a data-provenance bug in [Dagster](https://github.com/dagster-io/dagster) and documents a patch against `dagster-io/dagster` at commit `4b89820c`, with the regression tests written for it and their results.

Upstream PR: (pending) <!-- TODO: insert the upstream pull request link here -->

The patch is not presented as new or original work. It is a patch against `4b89820c`; the upstream status line above is where its relationship to upstream is recorded.

## The bug

When a graph-backed asset fails partway through its ops and the run is re-executed from failure, Dagster skips the ops that already succeeded and reuses their saved outputs. The materialization written by the retry, however, records the upstream data versions that are current at retry time, not the versions the reused outputs were computed from.

So if the upstream asset was materialized again between the failure and the retry, the downstream asset is marked `FRESH` even though its value came from the older upstream data. Nothing flags it for a rerun.

Where it comes from: input provenance is built in `_core/execution/plan/execute_step.py` (`_get_input_provenance_data`) from the latest upstream records that `_core/execution/context/data_version_cache.py` fetches when the step starts. That is correct for a normal run, but not for inputs loaded from a parent run.

## Reproduction

`fs_io_manager`, in-process executor, a job that selects only `derived`:

```python
@dg.asset(config_schema={"value": int})
def upstream(context):
    v = context.op_config["value"]
    return dg.Output(v, data_version=dg.DataVersion(str(v)))

@dg.op
def checkpoint(value):
    return value

@dg.op
def finish(context, value):
    if context.run.parent_run_id is None:
        raise dg.Failure("fail after checkpoint")
    return value

@dg.graph_asset
def derived(upstream):
    return finish(checkpoint(upstream))
```

1. Materialize `upstream` with value `1`.
2. Run the `derived` job. It fails in `finish`.
3. Materialize `upstream` with value `2`.
4. Re-execute the failed run with `ReexecutionOptions.from_failure`.

Today only `derived.finish` runs, and it receives value `1`, but the data provenance of the new materialization of `derived` says `upstream` was at version `"2"`, and the stale status of `derived` is `FRESH`.

Expected:

- A materialization written by a re-execution records, for each upstream asset, the data version its value was actually computed from. This also holds when the reused input was consumed in an earlier run of a chain of retries. Stale status and stale causes follow from that provenance.
- Steps that already succeeded are still reused, not run again.
- If the upstream has not changed since the first attempt, the asset is up to date after the retry.
- A re-executed step that loads the upstream value itself still records the current upstream version. Runs that are not re-executions are not affected.

## What the patch does

Before building input provenance, the step works out whether it is loading outputs produced by an earlier run, and if so at what point in time. Provenance for an upstream asset is then read as of that timestamp instead of "now".

Files touched:

| File | Change |
| --- | --- |
| `python_modules/dagster/dagster/_core/execution/plan/execute_step.py` | `_get_input_provenance_data` consults the as-of version for inputs whose outputs come from an ancestor run. New helpers `_get_reused_output_source_timestamp` (earliest ancestor run whose outputs this step loads, from its start time; `None` when every input is produced in this run) and `_step_loads_asset_directly` (keeps current behavior when the re-executed step loads the upstream asset itself). |
| `python_modules/dagster/dagster/_core/execution/context/data_version_cache.py` | New `get_input_asset_version_info_as_of(key, before_timestamp)` with its own cache, `_get_input_asset_event_before` (an `EventRecordsFilter` with `before_timestamp`, materializations then observations), and `_build_input_asset_version_info` factored out of `_fetch_input_asset_version_info` so both paths share the partition-aware logic. |
| `python_modules/dagster/dagster/_core/execution/context/system.py` | `StepExecutionContext.get_input_asset_version_info_as_of` and `get_source_run_id` pass-throughs. |
| `python_modules/dagster/dagster_tests/execution_tests/versioning_tests/test_reexecution_data_provenance.py` | New regression tests. |

Apply with `git apply reexecution_data_provenance.patch` from the root of a Dagster checkout at `4b89820c`.

## Test results

| Suite | Result |
| --- | --- |
| New `test_reexecution_data_provenance.py` | 4 passed |
| `dagster_tests/execution_tests/versioning_tests` | 40 passed |
| `dagster_tests/core_tests/instance_tests/test_instance_reexecution.py` | 10 passed |
| `dagster_tests/execution_tests/execution_plan_tests/test_execution_plan_reexecution.py` | 4 passed |

The four new tests cover: a retry recording the version the reused step consumed (provenance `"1"`, `derived` `STALE`, `checkpoint` not run again); a retry of a retry with the upstream changing before each retry (provenance still `"1"`); a retry with the upstream unchanged (`FRESH`); and a re-executed step that loads the upstream itself (records the current version, `FRESH`).

## Known limitations

1. **Partitioned inputs are not reconstructed as of a point in time.** The version of a partitioned upstream is a hash over the versions of all of its dependency partitions, so `get_input_asset_version_info_as_of` falls back to the latest version info for partitioned inputs. A partitioned dependency can therefore still record the retry-time version.
2. **The as-of point is the ancestor run's start time** (its create time when the start time is missing), used as a proxy for when the reused output was computed. An upstream materialization that landed after the ancestor run started but before the step that consumed it executed would not be picked up. The lookup also needs the upstream's event records to still be present in the instance's event log.

## What is in this repository

- `reexecution_data_provenance.patch` - the patch itself.
- `tests/test_reexecution_data_provenance.py` - the regression test file, the same content the patch adds at `python_modules/dagster/dagster_tests/execution_tests/versioning_tests/test_reexecution_data_provenance.py`.
- `TASK.md` - the task specification this work answers.
