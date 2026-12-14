% Include content from [../CONTRIBUTING.md](../CONTRIBUTING.md)
```{include} ../CONTRIBUTING.md
```

## Building locally
Building Migration Manager locally requires a current version of `mkosi` and `libnbd-dev`,
and should work on most Linux distributions. The UI additionally requires `yarn`.

After cloning the repository from GitHub, simply run:

    make install

This will build and install the daemon, CLI, and worker binaries, as well as the UI and worker image.

To only build the binaries, run:

    make

To only build the UI, run:

    make -C ui

To only build the worker image:

    make -C worker

Then, simply run `migration-managerd` to start the daemon, and `migration-manager` for the CLI.

## Testing
To run the test suite, run:

    make test

### End-to-end migrations

The hidden `migration-manager test` command runs migrations using existing batches in a configured test environment.
Capture the current selection without changing the environment:

    migration-manager test prepare --batch batch-a --results-dir ./test-results

To fully reset the batches, migrate, and compare target properties:

    migration-manager test run --batch batch-a --batch batch-b --timeout 60m --results-dir ./test-results

Batch names are matched case-insensitively. An exact match takes precedence when names differ only by case.
If the selection is ambiguous or selects the same batch twice, the command stops before resetting any batches.
The CLI logs UTC timestamps and prints the initial migration count, batch states, and instance states, then only changes.
The run record still captures every poll.

Full reset deletes completed target VMs and their migration volumes and restores previously running source VMs.
New queue entries preserve the original source power state independently of target start/stop overrides.
Full reset uses that snapshot to restore the source to running or stopped; older entries retain legacy restoration behavior.
Successful runs retain the targets; failures trigger cleanup with an additional `--cleanup-timeout` budget.
The main timeout includes preparation, reset, source sync, migration, and verification.
Connection setup is also bounded; configure trusted TLS client authentication or a local Unix socket beforehand.
Autonomous runs do not prompt for certificates or initiate interactive OIDC authentication.
Use `--expected-version <version>` to reject a different daemon release before any reset.
Use the same results directory for runs sharing a lab to prevent overlapping invocations.

Each run saves a separate JSON record with the source baseline, versions, queue history, target observations, and individual check results.
The same directory contains a self-contained `result.html`, refreshed at each saved checkpoint, including during recovery.
Open it directly in a browser for the run status, migration progress, individual comparisons, cleanup state, and captured diagnostics.
The page reloads every five seconds during an active run and warns when the report is over ten seconds old.
Long operations or polling intervals can delay updates. Use the top-right controls to refresh manually or switch themes.
The cleanup count appears only during reset and source sync. If cleanup remains unfinished after a run, the report lists the affected batches and the recovery command.
The report remembers collapsed sections across automatic refreshes. Spinners identify active migrations, and pending verification results show Waiting.
The Activity Log shows the same timestamped progress messages as the CLI, newest first.
The HTML embeds its styles and diagnostic previews and needs no network connection to display the results.

Resource links open batches, instances, sources, targets, queue entries, and worker logs in the current Migration Manager UI.
The base URL is inferred from the CLI's HTTPS remote; local socket connections try the daemon's worker endpoint or explicit network bind address.
Wildcard bind addresses cannot identify a public URL. Set `--ui-url https://manager.example` on `test prepare` or `test run`
when using a reverse proxy or when the inferred address is not browser-accessible.
The override changes report links only; authentication and recovery still use the original daemon connection.
Links require access and authentication to the live UI, and some resources may no longer exist after cleanup.
Both the JSON record and HTML report are written privately and contain captured diagnostic data.
Migration counters retain the last observation owned by this run, including after cleanup; replacement runs are excluded.
Skipped or incomplete verification is displayed separately from passing checks.
If HTML export fails, the runner warns and saves `report_error` in the JSON record while continuing journal updates and cleanup.
After fixing the export location, `test recover <run-id>` also regenerates the report when no cleanup remains.

Worker log previews modified during the run are captured before failure cleanup and at successful completion.
Previews retain at most 10,000 recent lines and 1 MiB per session, with size and truncation metadata.
Diagnostic collection has a bounded budget; unavailable logs are recorded separately from migration check failures.
The report compares the VMware inventory synced before migration, expected Incus settings, and observed Incus values.
It marks overrides and network mappings, and shows N/A where no source value is available.
For managed bridge and OVN networks, it checks the configured IPv4 address when the source supplied one.
Checks cover identity, CPU, memory, architecture, firmware, power, TPM presence, MAC addresses, network placement, and migrated disks.
Disk capacity must be at least the source size to allow storage backend rounding.
Observations identify whether capacity came from storage state or volume configuration; unavailable capacities fail verification.

Verification starts as soon as the runner observes an individual migration finish.
The runner continues polling other migrations while it checks the target and retries pending guest agents.
The run waits for all selected batches and enabled checks to finish before reporting success.

Verification waits for agent-reported guest processes on running targets by default. Use `--check-agent=false` to skip this check.
This check never starts a stopped VM and is skipped when the VM is configured to remain stopped.
File contents and application health are not checked.
The `checks_passed` result means the configured checks passed; `--verify=false` records only `migration_complete`.

After an abrupt termination or failed cleanup, recover the recorded run before starting another:

    migration-manager test recover <run-id> --timeout 5m --results-dir ./test-results

Recovery performs cleanup only and records `recovered`, preserving the original test results and diagnostics.
Each batch is journaled before reset begins and removed from the pending list after cleanup succeeds.
Interrupted recovery can be retried; batches already cleaned up are skipped.
An interrupted test is never marked as passed by recovery.

The `.run.lock` file persists and identifies a run requiring recovery.
The operating system releases the lock when its process exits; do not delete the file to bypass it.
Run and recovery commands must share the same results directory when using the same lab.
Recovery checks the original daemon endpoint and certificate fingerprint, batch definitions, and queued instance IDs.
The daemon also checks migration attempt ownership under its reset locks, rejecting replacement attempts with HTTP 412.
Failed full cleanup stops an active batch and retains its queue records for retry.
Custom disk cleanup records its plan on the target VM before detaching and deleting volumes, retaining that plan until deletion succeeds.
Changed certificates or definitions, damaged records, and older record schemas require manual review.

The runner requires a daemon advertising `migration_test_guarded_reset` and, for verification, `migration_target_observation`.
Historical releases without these capabilities require backports and cannot be tested by this runner as shipped.
Client and daemon versions are recorded; release installation and selection remain the lab operator's responsibility.
No GitHub polling, CI integration, dedicated UI view, or status server is included.

Before considering the suite validated, run repeated VMware-to-Incus migrations in the lab, including source power overrides,
multiple disks and networks, timeouts, interrupted cleanup and recovery, and target storage failures.
File integrity and application health assertions remain future extensions if required for workload-level acceptance.
