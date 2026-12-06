#!/usr/bin/env python3
"""Select quick tests using test names, textual references and package membership."""
import os
import pathlib
import re
import subprocess
import sys


# Sources whose tests live in differently named files. Each consumer must
# still define tests.
SUPPLEMENTAL_CONSUMERS = {
    # Measured XPU admission samples idle cards before any assignment (#2586).
    'internal/myce/host_inventory_observer.go': ('inventory_pacing_test.go',),
    'internal/myce/device_telemetry.go': ('inventory_pacing_test.go',),
    'internal/myce/worker_attempts.go': ('inventory_pacing_test.go',),
    'internal/myce/memory_planning.go': ('memory_pools_test.go',),
    'internal/myce/memory_pools.go': ('memory_pools_test.go',),
    'internal/myce/memory_pressure.go': ('memory_pools_test.go',),
    'internal/myce/memory_pressure_compat.go': ('memory_pools_test.go',),
    'internal/myce/launch_capacity.go': ('memory_pools_test.go',),
    'internal/myce/memory_room.go': ('memory_admission_test.go',),
    'internal/myce/checkpoint_store_read.go': ('checkpoint_files_test.go',),
    'internal/myce/native_namespace_other.go': ('native_group_test.go',),
    'internal/myce/model_store.go': ('files_test.go',),
    'internal/myce/file_inventory.go': ('files_test.go',),
    'internal/myce/upload_paths.go': ('files_test.go',),
    'internal/myce/environments.go': ('disk_sweep_dev_test.go',),
    'internal/myce/worker_disk_candidates.go': ('disk_sweep_dev_test.go',),
    'internal/jobfiles/clone_darwin.go': ('blob_store_test.go',),
    'internal/jobfiles/clone_linux.go': ('blob_store_test.go',),
    'internal/jobfiles/clone_other.go': ('blob_store_test.go',),
    'internal/myce/worker_file_sweep.go': ('privacy_recovery_test.go',),
    'internal/myce/queue_contact.go': ('control_clock_test.go',),
    'internal/myce/queue_http_request.go': ('request_health_test.go', 'output_upload_test.go'),
    'internal/myce/hold_portability.go': ('scenario_backend_test.go',),
    'internal/myce/planner_snapshot.go': ('scenario_backend_test.go',),
    'internal/myce/placement_adapter.go': ('scenario_backend_test.go',),
    'internal/myce/planner_status.go': ('scenario_backend_test.go',),
    'internal/myce/model_placement.go': ('scenario_backend_test.go',),
    'internal/myce/worker_memory_refusal.go': ('launch_capacity_test.go',),
    'internal/myce/owner_signals_darwin.go': ('owner_freeze_test.go',),
    'internal/myce/worker.go': ('machine_worker_test.go',),
    'internal/myce/observation_cache_budget.go': ('status_read_test.go',),
    'internal/myce/telemetry_budget.go': ('request_timing_test.go', 'queue_mutex_test.go'),
    'internal/myce/checkin_persistence_benchmark_test.go': ('queue_persistence_test.go',),
    'internal/myce/queue_persistence_read.go': ('queue_persistence_test.go',),
    'internal/myce/queue_startup_readahead_linux.go': ('queue_persistence_test.go',),
    'internal/myce/queue_startup_readahead_other.go': ('queue_persistence_test.go',),
    'internal/myce/shared_queue_rows.go': ('shared_queue_postgres_test.go', 'shared_queue_fencing_test.go'),
    'internal/myce/install_manager.go': ('install_matrix_test.go',),
    'internal/myce/worker_custodian.go': ('worker_custodian_unit_test.go',),
    'internal/myce/worker_custodian_darwin.go': ('worker_custodian_unit_test.go',),
    'internal/myce/worker_custodian_linux.go': ('worker_custodian_unit_test.go',),
    'internal/myce/worker_custodian_gate.go': ('worker_custodian_unit_test.go',),
    'internal/myce/custodian_descendants_darwin.go': ('worker_custodian_unit_test.go',),
    'internal/myce/custodian_descendants_other.go': ('worker_custodian_unit_test.go',),
    'internal/myce/fleet_adoption.go': ('fleet_normal_test.go',),
    'internal/myce/fleet_handover.go': ('fleet_normal_test.go',),
}


# Each production incident's fix selects the test that reproduces it.
INCIDENT_TESTS = {
    'host_maintenance_test.go': ('host_maintenance.go', 'client_host_maintenance.go', 'internal/cli/host.go'),  # #2503
    'disk_demand_floor_test.go': ('cache_references.go', 'disk_headroom.go', 'disk_sweep.go', 'fan_out.go',
                                  'machine_placement.go', 'placement_adapter.go', 'variant_status.go',
                                  'worker_disk_budget.go'),  # #2655
    'worker_custodian_linux_test.go': ('worker_custodian.go', 'worker_custodian_recovery.go', 'worker_recovery.go'),  # #2583
    'measured_ram_test.go': ('engine.go', 'measured_ram.go', 'memory_pools.go', 'memory_stop.go', 'start_deadline.go'),  # #2584
    'startup_device_oom_test.go': ('attempt_outcome.go', 'attempt_resource.go', 'diagnostics.go', 'execution_findings.go',
                                   'host_avoidance.go', 'native_group.go', 'worker.go'),  # #2591
    'memory_expected_test.go': ('memory_estimator.go', 'memory_pools.go', 'placement_adapter.go'),  # #2591
    'profile_target_test.go': ('placement_adapter.go',),  # #2592
    'container_refusal_linux_test.go': ('attempt_outcome.go', 'container_command.go', 'container_socket_linux.go',
                                        'diagnostics.go', 'memory_envelope.go', 'native_credentials_linux.go',
                                        'native_exec_linux.go', 'native_isolation_linux.go',
                                        'native_isolation_refusal.go', 'worker.go'),  # #2597
    'memory_pools_test.go': ('memory_estimator.go', 'memory_expected.go', 'start_deadline.go'),  # #2599
    'launch_capacity_test.go': ('launch_capacity.go', 'start_deadline.go'),  # #2599
    'checkpoint_restart_test.go': (
        'attempt_outcome.go', 'checkpoint_files.go', 'checkpoint_launch.go', 'checkpoint_migration.go',
        'checkpoint_ownership.go', 'checkpoint_recovery.go', 'checkpoint_transfer.go', 'diagnostics.go',
        'file_checkpoint.go', 'file_retention.go', 'history_retention.go',
        'job_pause.go', 'jobfiles_worker.go', 'queue.go', 'worker.go'),  # #2635
    'checkpoint_stop_dev_test.go': ('queue.go',),  # #2637
    'checkpoint_direct_test.go': ('checkpoint_direct.go', 'checkpoint_migration.go', 'checkpoint_progress.go',
                                  'checkpoint_local.go', 'checkpoint_files.go', 'jobfiles_adapter.go',
                                  'jobfiles_worker.go', 'queue.go', 'worker.go', 'worker_attempts.go',
                                  'worker_recovery.go'),  # #2636
    'checkpoint_files_test.go': (
        'jobfiles_adapter.go', 'internal/jobfiles/checkpoint.go',  # #2696
        'checkpoint_files.go', 'checkpoint_io.go', 'client_adaptive.go',
        'client_error_cause.go', 'file_checkpoint.go', 'files.go', 'health_alerts.go', 'health_remaining.go',
        'http.go', 'input_transfer.go', 'jobfiles_worker.go', 'privacy.go', 'types.go', 'worker_attempts.go',
        'worker_data.go', 'worker_files.go', 'worker_recovery.go', 'internal/filestore/uploads.go',
        'internal/filestore/transfer.go', 'internal/filestore/blobs.go'),  # #2695
    # #2723, #2724, #2726, #2727
    'preparation_preemption_test.go': ('placement_adapter.go', 'environments.go', 'internal/placement/place.go',
                                       'internal/placement/fences.go'),
    'current_protocol_test.go': ('placement_adapter.go', 'internal/placement/place.go'),
    'rank_reclaim_test.go': ('placement_adapter.go', 'environments.go', 'internal/placement/place.go'),
}
# Real workers move, refuse, restart and end attempts in these scenarios
# (plan item 7b); the worker's launch and stop sources select them.
INCIDENT_TESTS['worker_move_scenario_test.go'] = (
    'attempt_move.go', 'availability.go', 'events.go', 'owner_freeze.go', 'process_tree.go',
    'worker.go', 'worker_attempts.go', 'worker_custodian.go', 'worker_recovery.go',
    'worker_restart.go', 'worker_sleep.go')
INCIDENT_CONSUMERS = {}
for _consumer, _sources in INCIDENT_TESTS.items():
    for _source in _sources:
        _key = _source if '/' in _source else f'internal/myce/{_source}'
        INCIDENT_CONSUMERS.setdefault(_key, []).append(_consumer)


# Core functions that TestScenario executes, from its coverage profile. A core
# change with no directly related test can use the scenario when every
# function it touches is listed here.
# Regenerate with: python3 scripts/gate-related.py --scenario-functions
SCENARIO_FUNCTIONS_FILE = pathlib.Path(__file__).with_name('gate-scenario-functions.tsv')
SCENARIO_FUNCTIONS = None


def scenario_functions():
    global SCENARIO_FUNCTIONS
    if SCENARIO_FUNCTIONS is None:
        SCENARIO_FUNCTIONS = set()
        if SCENARIO_FUNCTIONS_FILE.exists():
            for line in SCENARIO_FUNCTIONS_FILE.read_text().splitlines():
                if line and not line.startswith('#'):
                    SCENARIO_FUNCTIONS.add(tuple(line.split('\t')))
    return SCENARIO_FUNCTIONS


def write_scenario_functions():
    profile = pathlib.Path(subprocess.check_output(['mktemp'], text=True).strip())
    try:
        subprocess.run(['go', 'test', '-count=1', '-coverprofile', str(profile),
                        '-coverpkg=mycelium/internal/myce', './internal/myce',
                        '-run', '^TestScenario$'], check=True)
        rows = set()
        for line in subprocess.check_output(['go', 'tool', 'cover', '-func', str(profile)], text=True).splitlines():
            fields = line.split()
            if len(fields) == 3 and fields[0].startswith('mycelium/internal/myce/') and fields[2] != '0.0%':
                rows.add((fields[0].split(':')[0].rsplit('/', 1)[1], fields[1]))
    finally:
        profile.unlink()
    SCENARIO_FUNCTIONS_FILE.write_text(
        '# Generated by: python3 scripts/gate-related.py --scenario-functions\n' +
        ''.join(f'{f}\t{n}\n' for f, n in sorted(rows)))


def changed_functions(name, base, diff):
    """Top-level function names a diff touches, or None if it changes other code."""
    def spans(text):
        out, current = [], None
        for number, line in enumerate(text.splitlines(), 1):
            match = re.match(r'func (?:\([^)]*\) )?(\w+)', line)
            if match:
                current = [match[1], number, None]
            elif current and line == '}':
                current[2] = number
                out.append(tuple(current))
                current = None
        return out

    def owners(text, lines, removed_from=None):
        found = set()
        table = spans(text)
        source = text.splitlines()
        for number in lines:
            owner = next((n for n, start, end in table if start <= number <= end), None)
            if owner:
                found.add(owner)
                continue
            raw = source[number - 1] if 0 < number <= len(source) else ''
            line = raw.strip()
            if not line or line.startswith('//') or line.startswith('import') or re.match(r'^"[^"]*"$|^\w+ "[^"]*"$|^\)$', line):
                continue
            # A declaration whose name is gone from the file is checked by the build.
            declared = re.match(r'(?:const|var|type)\s+(\w+)|\t(\w+)\b', raw)
            if removed_from is not None and declared and not re.search(rf'\b{declared[1] or declared[2]}\b', removed_from):
                continue
            return None
        return found

    new_text = pathlib.Path(name).read_text()
    old_text = git('show', f'{base}:{name}') if name in git('ls-tree', '-r', '--name-only', base, '--', name) else ''
    new_lines, old_lines = [], []
    for old_start, old_len, new_start, new_len in re.findall(r'^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@', diff, re.M):
        old_lines += range(int(old_start), int(old_start) + int(old_len or 1))
        new_lines += range(int(new_start), int(new_start) + int(new_len or 1))
    found_new, found_old = owners(new_text, new_lines), owners(old_text, old_lines, new_text)
    if found_new is None or found_old is None:
        return None
    # The build already proves nothing still calls a function removed whole.
    return found_new | (found_old & {n for n, _, _ in spans(new_text)})


PYTHON_CLIENT = ('@python-client', 'test_client.DevTests.test_consumer_skill_examples')


def changed_symbols(diff):
    symbols = set()
    for receiver, method in re.findall(
            r'^(?:@@.*?@@ |[+-])func (?:\(([^)]*)\) )?([A-Z]\w*)', diff, re.M):
        # Read/Close/etc on private interface implementations are not references
        # to every unrelated reader/closer in the package. Match the concrete
        # receiver instead; conventional tests still cover helper-only callers.
        types = re.findall(r'[A-Za-z_]\w*', receiver)
        if types and (types[-1][0].islower() or (types[-1], method) == ('Worker', 'Run')):
            # Worker.Run otherwise picks up every testing.T.Run subtest.
            symbols.add(types[-1])
        else:
            symbols.add(method)
    symbols.update(re.findall(r'^[+-](?:type|var|const) ([A-Z]\w*)', diff, re.M))
    return symbols


def git(*args):
    return subprocess.check_output(['git', *args], text=True)


def package_tests(directory):
    for test_file in directory.glob('*_test.go'):
        for block in re.split(r'(?=^func )', test_file.read_text(), flags=re.M):
            test = re.match(r'func (Test\w*)\(', block)
            if test and test[1] != 'TestMain' and not test[1][4:5].islower():
                yield test[1], block


def referencing_tests(tests, symbols):
    if not symbols:
        return set()
    reference = re.compile(r'\b(?:' + '|'.join(sorted(symbols)) + r')\b')
    return {test for test, block in tests if reference.search(block)}


def fallback_tests(path, touched):
    # Private helpers and unchanged declarations can still identify consumers
    # when the diff has no exported symbols or even no tracked hunks.
    candidates = list(package_tests(path.parent))
    tests = referencing_tests(candidates, touched)
    if tests:
        return tests
    declarations = re.findall(r'^(?:func (?:\([^)]*\) )?|(?:const|var|type) )([A-Za-z_]\w*)',
                              path.read_text(), re.M)
    return referencing_tests(candidates, set(declarations)) or {test for test, _ in candidates}


def select(base):
    # A moving main may contain changes this PR never made. Compare from the
    # common ancestor even when the caller explicitly supplies origin/main;
    # ancestor SHAs still select the requested wider batch.
    base = git('merge-base', 'HEAD', base).strip()
    if git('diff', '--name-only', base, '--', 'go.mod', 'go.sum').strip():
        raise ValueError('module dependencies changed')
    changed = sorted(set((git('diff', '--name-only', base) +
                          git('ls-files', '--others', '--exclude-standard')).splitlines()))
    packages = {}
    core_directory = pathlib.Path('internal/myce')
    for name in changed:
        if not name.endswith('.go'):
            continue
        path = pathlib.Path(name)
        # Incident tests must survive the package-specific selection branches.
        incident_tests = set()
        for consumer in INCIDENT_CONSUMERS.get(name, ()):
            test_file = core_directory / consumer
            if test_file.exists():
                incident_tests.update(re.findall(r'^func (Test\w+)\(', test_file.read_text(), re.M))
        if incident_tests:
            packages.setdefault(core_directory, set()).update(incident_tests)
        if path.parent == pathlib.Path('internal/filestore') and not path.exists():
            continue  # The package moved to jobfiles, which selects the replacement tests.
        if path.parent == pathlib.Path('cmd/statusdoc'):
            packages.setdefault(pathlib.Path('internal/statusdoc'), set()).add('TestStatusFields')
            continue
        cli_directory = pathlib.Path('cmd/myce')
        if path.parent == cli_directory or path.parent == pathlib.Path('internal/cli'):
            packages.setdefault(cli_directory, set()).update(
                test for source in cli_directory.glob('*_test.go')
                for test in re.findall(r'^func (Test\w+)\(', source.read_text(), re.M))
            continue
        if path.parent == pathlib.Path('internal/release'):
            packages.setdefault(pathlib.Path('internal/release'), set()).update((
                'TestReleaseVerifiedAssemblySigning', 'TestReleaseBuildEntry', 'TestReleaseSignsDarwinBeforeManifest'))
            packages.setdefault(cli_directory, set()).update((
                'TestReleaseBuildTargetsList',
                'TestReleaseApproveUsesInstalledAuthorityWithoutReconfiguration',
                'TestReleaseVersionRefusesWrongArtifactProtocolOrTarget'))
            continue
        if name in ('internal/myce/install.go', 'internal/myce/install_preserve.go',
                    'internal/myce/install_worker_argv.go', 'internal/myce/install_workflow.go',
                    'internal/myce/installed_service.go', 'internal/myce/enrollment_workflow.go'):
            packages.setdefault(cli_directory, set()).update(('TestInstalledServiceArgv', 'TestInstallDryRunLeavesMachineAlone'))
            packages.setdefault(pathlib.Path('internal/myce'), set()).update((
                'TestInstallQueueExecStartOverride', 'TestInstallSnapshotPublicationRollback',
                'TestInstallRefusesWorkerArgvOnlySettings', 'TestInstallRepairsJoiningAddressWithSavedPin',
                'TestEnrollmentReleaseSignedUpdatePreservesCatalogs'))
            continue
        if name in ('internal/myce/queue_service.go', 'internal/myce/queue_service_shared.go',
                    'internal/myce/queue_startup.go', 'internal/myce/worker_startup.go',
                    'internal/myce/node_runtime.go'):
            packages.setdefault(cli_directory, set()).update((
                'TestDevStandaloneSmoke', 'TestInstalledServiceArgv', 'TestQueueBindStopIsSuccessful'))
            # Generic Run and Serve names match steady-state runtime tests
            # that never launch either of these foreground entry points.
            packages.setdefault(pathlib.Path('internal/myce'), set()).update((
                'TestWireSchemas', 'TestSharedQueueMemberServiceRemoteAuthority'))
            continue
        if name in ('internal/jobfiles/source.go', 'internal/jobfiles/source_links.go', 'internal/jobfiles/identify.go'):
            packages.setdefault(pathlib.Path('internal/jobfiles'), set()).update((
                'TestProfileSourceExplicitAndStable', 'TestProfileSourceKeepsInTreeSymlinks',
                'TestProfileSourceBoundsBranchingSymlinks'))
            if path.name == 'identify.go':
                packages.setdefault(pathlib.Path('internal/jobfiles'), set()).add('TestFreezePathVerifiesAndCleansPartialFile')
            packages.setdefault(pathlib.Path('internal/myce'), set()).add('TestJobSourceExtractionAndInputCustody')
            packages.setdefault(cli_directory, set()).add('TestScenarioWorker')
            continue
        if name == 'internal/myce/client_run_outputs.go':
            # The dev scenario preflights, uploads, runs, and verifies an inline
            # output. PreparedRun.Close and Submit are too broad for text matching.
            packages.setdefault(cli_directory, set()).add('TestScenarioWorker')
            continue
        if name == 'internal/myce/client_controls.go':
            packages.setdefault(cli_directory, set()).add('TestScenarioWorker')
            continue
        if name == 'internal/myce/client_status_view.go':
            packages.setdefault(cli_directory, set()).update((
                'TestScenarioWorker', 'TestStatusJSONQueueCapabilities',
                'TestStatusFullIDsAndOneBasedAttempts'))
            continue
        client_tests = {
            'client_submit_files.go': ('TestStageLocalInputsRejectsEscapingSymlink',),
            'client_wait_jobs.go': ('TestWaitJobsRejectsInvalidTLSAuthority',),
            'client_result_files.go': ('TestClientResultFilesStayUnderSelectedRoot',),
        }
        if path.parent == pathlib.Path('internal/myce') and path.name in client_tests:
            packages.setdefault(path.parent, set()).update(client_tests[path.name])
            packages.setdefault(cli_directory, set()).update(('TestScenarioWorker', 'TestWaitExitsAfterRealParentExit'))
            continue
        cli_client_source = path.parent == pathlib.Path('internal/myce') and path.name in (
            'client_authority.go', 'client_local_files.go', 'client_logs.go',
            'dev_command.go', 'extension_skeleton.go', 'extension_local_workflow.go', 'file_import_client.go',
            'invite_creation.go',
        )
        if cli_client_source:
            packages.setdefault(cli_directory, set()).update(('TestScenarioWorker', 'TestDevStandaloneSmoke'))
        if path.parent == pathlib.Path('internal/submission'):
            packages.setdefault(path.parent, set()).update((
                'TestEntryStorageFailureCause', 'TestEntryStorageNamesAuthoredInput',
                'TestEntryQueueFailurePersistsIntent', 'TestEntrySubmissionRejectionCause'))
            packages.setdefault(cli_directory, set()).add('TestScenarioWorker')
            continue
        if path.parent == pathlib.Path('internal/authoring'):
            packages.setdefault(path.parent, set()).update((
                'TestAdapterQuality', 'TestAdapterDeclaredIsolation', 'TestWallTimeAdapterLowering',
                'TestAdapterNativeRecipeBeforeResultWrapping', 'TestAdapterPlatformNarrowing',
                'TestEntryRequirementReasonsResolve', 'TestEntryOSOnlyPrebuiltError',
                'TestSpecResolveRejectsEscapingInputMappings', 'TestExistingEntryDefaultSubmissionKey'))
            packages.setdefault(cli_directory, set()).add('TestScenarioWorker')
            continue
        if path.parent == pathlib.Path('internal/jobfiles') or name in (
                'internal/myce/jobfiles_adapter.go', 'internal/myce/jobfiles_bundle.go',
                'internal/myce/jobfiles_worker.go', 'internal/myce/checkpoint_legacy_compat.go'):
            if path.parent == pathlib.Path('internal/jobfiles'):
                test_files = path.parent.glob('*_test.go')
                packages.setdefault(path.parent, set()).update(
                    test for source in test_files
                    for test in re.findall(r'^func (Test\w+)\(', source.read_text(), re.M))
            core = packages.setdefault(pathlib.Path('internal/myce'), set())
            core.add('TestScenario')
            if path.name in ('transfer.go', 'jobfiles_worker.go'):
                core.update(('TestDownloadFileRelativeSymlinkedCWD',
                             'TestLocalFilesQueueStoreAndLateMirrorFence'))
            if path.name == 'jobfiles_worker.go':
                core.add('TestSmallOutputPublicationChangedSourceAndFence')
            if path.name in ('checkpoint_legacy.go', 'checkpoint_legacy_compat.go'):
                core.update(('TestCheckpointMigrationResumesBothLegacyLayouts',
                             'TestLocalFirstTornAndUnsupportedGenerations',
                             'TestStoredCheckpointDurabilityStalenessAndOutputAcceptance'))
            if path.name in ('bundle.go', 'jobfiles_bundle.go'):
                core.add('TestSharedInputsNASTreeAndArchiveConfinement')
            packages.setdefault(pathlib.Path('cmd/myce'), set()).add('TestScenarioWorker')
            continue
        if path.parent == pathlib.Path('internal/scenario'):
            packages.setdefault(pathlib.Path('internal/myce'), set()).add('TestScenario')
            if path.name in ('client.go', 'wire.go'):
                packages.setdefault(pathlib.Path('cmd/myce'), set()).add('TestScenarioWorker')
            continue
        # Tagged worker defaults run in the standalone CLI smoke fixture, not
        # the core package's in-process synthetic host.
        if name == 'internal/myce/worker_probes_fake.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).add('TestDevStandaloneSmoke')
            continue
        # The shared fixture lifecycle is exercised through both real TestMains.
        if name == 'internal/testenv/lifecycle.go':
            for directory in ('internal/myce', 'cmd/myce'):
                packages.setdefault(pathlib.Path(directory), set()).add('TestPackageFixtureLifecycle')
            continue
        tests = incident_tests if path.parent == core_directory else set()
        stem = path.stem.removesuffix('_test')
        for test_file in path.parent.glob(stem + '*_test.go'):
            tests.update(re.findall(r'^func (Test\w+)\(', test_file.read_text(), re.M))
        for consumer in SUPPLEMENTAL_CONSUMERS.get(name, ()):
            test_file = path.parent / consumer
            if test_file.exists():
                tests.update(re.findall(r'^func (Test\w+)\(', test_file.read_text(), re.M))
        # Hunk headers identify the enclosing function; +/- declarations also
        # cover renamed functions and exported types/variables/constants.
        diff = git('diff', '--unified=0', base, '--', name)
        symbols = changed_symbols(diff)
        # Field-only struct edits need their direct tests even after test moves.
        if not tests and not symbols:
            symbols.update(re.findall(r'^[+-]\t([A-Z]\w*)\s+', diff, re.M))
        if symbols:
            tests.update(referencing_tests(package_tests(path.parent), symbols))
        touched = None
        if not tests:
            # Removed implementations/tests have nothing left to execute. Keep
            # surviving symbol consumers above.
            if not path.exists() or cli_client_source:
                continue
            if diff and path.parent == pathlib.Path('internal/myce') and not name.endswith('_test.go'):
                touched = changed_functions(name, base, diff)
                if touched is not None and all((path.name, f) in scenario_functions() for f in touched):
                    tests.add('TestScenario')
        if not tests and not name.endswith('_test.go'):
            tests = fallback_tests(path, touched)
        if not tests:
            # A benchmark-only test file has no tests to run; vet compiles it.
            if name.endswith('_test.go') and not re.search(r'^func Test\w+\(', path.read_text(), re.M):
                continue
            raise ValueError(f'no related tests for {name}')
        # The reflected Job schema includes nested types across this package.
        # Textual references miss field-only edits and indirect definitions (#413).
        if path.parent == pathlib.Path('internal/myce') and not name.endswith('_test.go'):
            tests.add('TestWireSchemas')
        packages.setdefault(path.parent, set()).update(tests)
    if any(name.startswith(('scripts/gate', '.mycelium/adapter.yaml')) for name in changed):
        packages.setdefault(pathlib.Path('cmd/myce'), set()).add('TestDevStandaloneSmoke')
    # Fixture paths are relative to the Go package's working directory. Match
    # direct literals in test bodies, including docs/examples-only changes.
    fixtures = [name for name in changed if not name.endswith('.go')]
    if fixtures:
        for name in git('ls-files', '--', '*_test.go').splitlines():
            path = pathlib.Path(name)
            if not path.is_file():
                continue
            references = ['"' + os.path.relpath(fixture, path.parent) + '"'
                          for fixture in fixtures]
            for block in re.split(r'(?=^func )', path.read_text(), flags=re.M):
                test = re.match(r'func (Test\w+)\(', block)
                if test and any(reference in block for reference in references):
                    packages.setdefault(path.parent, set()).add(test[1])
    selection = [(str(directory), '^(' + '|'.join(sorted(tests)) + ')$')
                 for directory, tests in sorted(packages.items())]
    # The consumer skill's runnable examples execute in the Python client suite,
    # which no Go test covers. Quick runs only that contract test (#1224).
    if any(name.startswith(('skills/', 'clients/python/')) for name in changed):
        selection.append(PYTHON_CLIENT)
    return selection


# Always-run canaries (#1224): cheap whole-output checks that textual selection
# missed on 2026-11-11 (planning digest, status rendering, durable restart).
# About 12 s of race test time. A canary renamed away fails test-gate-related.py.
CANARIES = {
    'internal/statusdoc': ('TestStatusFields',),
    'internal/myce': ('TestScenario', 'TestQueueClockSource', 'TestQueueClockLintPolicy',
                      'TestMovePathRepeatedLeaveIsFree', 'TestMovePathPreviousQueueLeaveIsFree', 'TestStatusReadPlanningEquivalence',
                      'TestStatusCompactRetainedEvidence', 'TestStatusPageRendersCompactStatus',
                      'TestPersistenceAndAssignmentRedelivery',
                      'TestEntryCoverageResourceFailuresKeepTypeEligible',
                      'TestInventoryObservationRestartAdmission',
                      'TestHostMemoryAllowanceCountsResidentAttempt',
                      'TestScarceHostYieldLeavesNonResumableMemoryHolder'),
    'cmd/myce': ('TestStatusFullIDsAndOneBasedAttempts',
                 'TestStatusJobShowsOneReasonLine',
                 'TestScenarioWorker'),
}


def with_canaries(selection, canaries=CANARIES):
    """Merge canaries into a selection; keep the standalone smoke for no-Go changes."""
    # Non-Go entries (@name) pass through; they never replace the Go smoke.
    extra = [entry for entry in selection if entry[0].startswith('@')]
    packages = {directory: set(pattern[2:-2].split('|'))
                for directory, pattern in selection if not directory.startswith('@')}
    if not packages:
        # gate.sh runs this smoke for an empty selection; canaries must not hide it.
        packages['cmd/myce'] = {'TestDevStandaloneSmoke'}
    for directory, tests in canaries.items():
        if pathlib.Path(directory).is_dir():
            packages.setdefault(directory, set()).update(tests)
    return [(directory, '^(' + '|'.join(sorted(tests)) + ')$')
            for directory, tests in sorted(packages.items())] + extra


if __name__ == '__main__':
    if sys.argv[1:] == ['--scenario-functions']:
        write_scenario_functions()
        sys.exit(0)
    try:
        for directory, pattern in with_canaries(select(sys.argv[1])):
            print(f'{directory}\t{pattern}')
    except ValueError as error:
        print(f'quick: {error}; run ./scripts/gate.sh full', file=sys.stderr)
        sys.exit(2)
