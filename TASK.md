Repository: https://github.com/dagster-io/dagster (cloned at 4b89820c; the code involved is unchanged on master as of 23a6e44c)

Title: Re-executing a graph-backed asset from failure records upstream data versions the asset never used

When a graph-backed asset fails partway through its ops, re-executing the run from failure skips the ops that already succeeded and reuses their saved outputs. The materialization written by the retry, however, records the upstream data versions that are current at retry time, not the versions the reused outputs were computed from. If the upstream asset was materialized again between the failure and the retry, the downstream asset is not marked stale even though its value came from the old upstream data, so nothing flags it for a rerun.

Reproduction (fs_io_manager, in-process executor, a job that selects only derived):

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

1. Materialize upstream with value 1.
2. Run the derived job; it fails in finish.
3. Materialize upstream with value 2.
4. Re-execute the failed run with ReexecutionOptions.from_failure.

Today only derived.finish runs, and it receives value 1, but the data provenance of the new materialization of derived says upstream was at version "2", and the stale status of derived is FRESH.

Expected behavior:
- When a re-execution writes a materialization, its data provenance records, for each upstream asset, the data version the asset's value was actually computed from. This also holds when the reused input was consumed in an earlier run of a chain of retries. Stale status and stale causes follow from that provenance.
- Steps that already succeeded are still reused, not run again.
- If the upstream has not changed since the first attempt, the asset is up to date after the retry.
- If the re-executed step loads the upstream value itself, recording the current upstream version is correct and stays as it is. Runs that are not re-executions are not affected.

Context: input provenance is built in _core/execution/plan/execute_step.py (_get_input_provenance_data) from the latest upstream records that _core/execution/context/data_version_cache.py fetches when the step starts. That is right for a normal run, but not for inputs loaded from a parent run.

Verification:
- Add regression tests in python_modules/dagster/dagster_tests/execution_tests/versioning_tests/test_data_versions.py:
  - The case above: provenance "1", derived is STALE, and checkpoint is not run again.
  - A retry of a retry, with the upstream changing before each retry: provenance is still "1".
  - The same flow with the upstream left unchanged: derived is FRESH.
- These must still pass: pytest python_modules/dagster/dagster_tests/execution_tests/versioning_tests python_modules/dagster/dagster_tests/core_tests/instance_tests/test_instance_reexecution.py python_modules/dagster/dagster_tests/execution_tests/execution_plan_tests/test_execution_plan_reexecution.py
