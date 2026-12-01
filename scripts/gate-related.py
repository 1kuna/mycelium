#!/usr/bin/env python3
"""Conventional test files plus direct textual references, not dependency analysis."""
import os
import pathlib
import re
import subprocess
import sys


# Private learning writers have consumers in differently named files (#493).
# Keep this explicit and bounded; this is not a transitive call graph.
MEMORY_CONSUMERS = ('process_memory_test.go', 'attempt_memory_facts_test.go')
SUPPLEMENTAL_CONSUMERS = {
    f'internal/myce/{source}.go': MEMORY_CONSUMERS
    for source in ('attempt_memory', 'memory_learning', 'memory_envelope',
                   'gpu_host_memory', 'capability_placement', 'work_history',
                   'memory_observation_identity', 'queue')
}

# The pool replay suite exercises the shared placement, admission and memory
# sample plumbing by way of real queue and worker entry points.
for _source in ('memory_planning', 'memory_pools', 'memory_room', 'memory_pressure',
                'memory_pressure_compat', 'launch_capacity', 'host_backfill'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{_source}.go'] = (
        'memory_pools_test.go', 'memory_pressure_test.go')

SUPPLEMENTAL_CONSUMERS['internal/myce/memory_stop_worker.go'] = ('memory_stop_test.go', 'rss_guard_test.go')

SUPPLEMENTAL_CONSUMERS['internal/myce/memory_learning.go'] = ('storage_envelope_test.go',)

SUPPLEMENTAL_CONSUMERS['internal/myce/checkpoint_store_read.go'] = ('checkpoint_files_test.go',)

# Compatibility guidance is exercised through the existing shared hold fixtures.
SUPPLEMENTAL_CONSUMERS['internal/myce/compatibility_hold.go'] = ('resolve_compatibility_test.go',)
SUPPLEMENTAL_CONSUMERS['internal/myce/host_obligations.go'] = ('host_backfill_test.go',)

# The owned-session sampler is shared by Darwin and foreground Linux dev.
SUPPLEMENTAL_CONSUMERS['internal/myce/process_memory_owned.go'] = (
    'rss_guard_native_test.go', 'process_memory_libproc_darwin_test.go')

# Platform signal capture helpers are covered by the shared native runner tests.
SUPPLEMENTAL_CONSUMERS['internal/myce/native_namespace_other.go'] = (
    'native_group_test.go', 'fault_evidence_test.go')
SUPPLEMENTAL_CONSUMERS['internal/myce/signal_evidence.go'] = (
    'fault_evidence_test.go',)
# The build-tagged fleet stability window has no tests of its own; the rollout
# tests wait it out (the synthetic end-to-end builds use the short one).
for _variant in ('fake', 'real'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/fleet_stability_{_variant}.go'] = (
        'fleet_upgrade_test.go',)

# Privileged descriptor inspection and its CLI still exercise ordinary recovery.
SUPPLEMENTAL_CONSUMERS['internal/myce/custodian_handles_linux.go'] = (
    'custodian_reconcile_test.go', 'custodian_reconcile_linux_test.go')

# Both platform recovery entry points share the exact-custody refusal tests.
for platform in ('linux', 'darwin'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/custodian_reconcile_{platform}.go'] = (
        'custodian_reconcile_test.go',)

# The queue's own fleet runtime loop is exercised with the worker runtime (#1393).
SUPPLEMENTAL_CONSUMERS['internal/myce/fleet_queue_runtime.go'] = (
    'fleet_runtime_test.go', 'fleet_upgrade_test.go')

# The shared CLI image helper has no test roots of its own. Exercise its real
# child-process launch and synthetic-probe boundary, including in quick mode.
SUPPLEMENTAL_CONSUMERS['cmd/myce/binary_test.go'] = ('dev_probes_test.go',)

# Observer teardown helpers are exercised by the real adapter journey.

# `result recover` is dispatched through resultCommand; its dev regressions live there.
SUPPLEMENTAL_CONSUMERS['cmd/myce/result_recover.go'] = ('result_test.go',)

# Bundle publication and custody regressions predate the retention/release split.
for source in ('file_retention', 'file_release', 'file_capacity'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = ('blob_gc_test.go',)

for platform in ('darwin', 'linux', 'other'):
    SUPPLEMENTAL_CONSUMERS[f'internal/filestore/clone_{platform}.go'] = ('store_test.go',)

SUPPLEMENTAL_CONSUMERS['internal/myce/worker_file_sweep.go'] = (
    'attempt_files_retention_test.go', 'scratch_retention_test.go',
    'owned_tree_test.go', 'privacy_recovery_test.go')

# PCI facts feed onboarding, worker inventory and backend descriptor dispatch.
SUPPLEMENTAL_CONSUMERS['internal/myce/pci_inventory.go'] = (
    'device_detection_test.go', 'device_inventory_family_test.go',
    'probe_consolidation_test.go', 'accelerator_backend_test.go')

# Contact/loss and outage decisions have fake-clock coverage in the clock tests.
SUPPLEMENTAL_CONSUMERS['internal/myce/queue_contact.go'] = ('control_clock_test.go',)
# The dev-only control recorder is exercised through the real worker and API.
SUPPLEMENTAL_CONSUMERS['internal/myce/dev_worker_trace.go'] = ('environments_cpu_test.go',)
SUPPLEMENTAL_CONSUMERS['internal/myce/history_persistence.go'] = (
    'control_clock_test.go', 'efficiency_test.go', 'queue_write_test.go')

# The wire scenarios exercise planner decisions at the actual check-in seam.
for source in ('planner_snapshot', 'planner_status', 'candidate_set'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = ('scenario_backend_test.go',)
SUPPLEMENTAL_CONSUMERS['internal/myce/idle_admission.go'] = ('idle_history_test.go',)
SUPPLEMENTAL_CONSUMERS['internal/myce/placement_support.go'] = ('resolve_test.go',)
SUPPLEMENTAL_CONSUMERS['internal/myce/placement_wait.go'] = ('environment_dead_end_test.go', 'fan_out_test.go')
SUPPLEMENTAL_CONSUMERS['internal/myce/worker_memory_refusal.go'] = ('launch_capacity_test.go',)
# The Linux owner probe and its constructor are exercised by the owner-signal tests.
SUPPLEMENTAL_CONSUMERS['internal/myce/owner_signals_darwin.go'] = ('owner_freeze_test.go',)
for source in ('owner_signals_linux', 'owner_signals_linux_probe'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = ('owner_signals_test.go',)
# The worker runtime also runs through helpers that hide the receiver type.
SUPPLEMENTAL_CONSUMERS['internal/myce/worker.go'] = ('machine_worker_test.go',)
# The platform assertion implementations share the worker power-policy tests.
for source in ('worker_awake_darwin', 'worker_awake_other'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = ('worker_awake_test.go',)
for source in ('worker_sleep', 'worker_sleep_darwin', 'worker_sleep_other'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = ('worker_sleep_dev_test.go',)
# Cold-load readiness alerts are reviewed through the readiness regressions.
SUPPLEMENTAL_CONSUMERS['internal/myce/readiness_health.go'] = ('readiness_review_test.go',)
# The one memory rule's charge, room and release regressions (#990).
SUPPLEMENTAL_CONSUMERS['internal/myce/memory_room.go'] = (
    'used_memory_charge_test.go', 'host_memory_growth_test.go', 'stale_memory_charge_test.go',
    'declared_host_memory_test.go', 'learned_memory_guard_test.go', 'host_release_search_test.go',
    'memory_admission_test.go', 'unified_launch_memory_test.go', 'metal_footprint_charge_test.go')

# Backend accounting policy feeds these existing memory/placement regressions.
SUPPLEMENTAL_CONSUMERS['internal/myce/memory_sizing_facts.go'] = (
    'attempt_memory_facts_test.go', 'process_memory_test.go',
    'memory_envelope_test.go', 'memory_observations_test.go')
SUPPLEMENTAL_CONSUMERS['internal/myce/model_readiness_resources.go'] = (
    'models_readiness_test.go', 'readiness_review_test.go', 'engine_probe_memory_test.go')

# Device-use ranking extends the existing placement regressions.
SUPPLEMENTAL_CONSUMERS['internal/myce/device_use.go'] = (
    'machine_placement_test.go', 'benchmark_test.go')

# Platform clone helpers are exercised through model snapshot staging.
for source in ('shared_clone_darwin', 'shared_clone_linux', 'shared_clone_other'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = ('model_snapshots_test.go',)
for platform in ('darwin', 'linux', 'other'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/model_snapshots_clone_{platform}_test.go'] = (
        'model_snapshots_test.go',)

# Local-volume platform probes are exercised through real installer preflight.
for source in ('model_root_local', 'model_root_local_darwin', 'model_root_local_linux', 'model_root_local_other'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = ('onboarding_storage_test.go',)

# The shared ledger's pressure tests exercise these private cache adapters.
for source in ('cache_references', 'worker_compiler_cache', 'worker_disk_candidates',
               'worker_hygiene_collection'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = ('worker_disk_budget_test.go',)
SUPPLEMENTAL_CONSUMERS['internal/myce/shared_input_custody.go'] = ('model_snapshots_test.go',)
# Shared staging and eligibility are exercised through these worker journeys.
SUPPLEMENTAL_CONSUMERS['internal/myce/shared_inputs.go'] = (
    'model_snapshot_resume_test.go', 'extension_shared_input_test.go')

# The monitor's tests predate the source split; it has no matching test filename.
SUPPLEMENTAL_CONSUMERS['internal/myce/engine_health.go'] = (
    'engine_recovery_test.go', 'engine_recovery_round3_test.go')

# Copy-runtime authorization is exercised through its lifecycle/maintenance
# consumers; the implementation predates the matching test filename convention.
SUPPLEMENTAL_CONSUMERS['internal/myce/worker_sync.go'] = (
    'sync_test.go', 'host_maintenance_work_test.go', 'server_entries_round4_test.go')

# Adaptive private budgets are exercised through their observable consumers.
SUPPLEMENTAL_CONSUMERS['internal/myce/observation_cache_budget.go'] = (
    'status_read_test.go',)
SUPPLEMENTAL_CONSUMERS['internal/myce/telemetry_budget.go'] = (
    'job_get_volume_test.go', 'request_timing_test.go', 'queue_mutex_test.go')
SUPPLEMENTAL_CONSUMERS['internal/myce/diagnostic_budget.go'] = (
    'evidence_budget_test.go', 'evidence_readiness_test.go')

# The non-race diagnostic benchmark has its correctness regressions here.
SUPPLEMENTAL_CONSUMERS['internal/myce/checkin_persistence_benchmark_test.go'] = (
    'queue_persistence_test.go',)
# Startup's private parallel reader shares the durable-state equivalence,
# corruption, rollback and adjacent-release regressions with the writer.
for source in ('queue_persistence_read', 'queue_startup_readahead_linux',
               'queue_startup_readahead_other'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = ('queue_persistence_test.go',)
# The host-load benchmark expands the shared candidate-cost planner fixture.
SUPPLEMENTAL_CONSUMERS['internal/myce/host_backfill_cost_test.go'] = (
    'checkin_candidate_cost_test.go',)
# Platform socket helpers implement transfer progress underneath file clients.
for source in ('file_socket_unix', 'file_socket_other'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = (
        'client_adaptive_test.go', 'file_transfer_test.go')

# The non-Linux Xe probe withholds telemetry; Linux exercises the read-only PMU
# implementation; portable device and admission tests exercise missing evidence.
SUPPLEMENTAL_CONSUMERS['internal/myce/xe_activity_other.go'] = (
    'xe_activity_linux_test.go', 'device_telemetry_test.go', 'discrete_fanout_sharing_test.go')
# The Xe VRAM query's platform halves have only unexported symbols; the portable
# test checks the production probe wires them and maps the reply (#2185).
for source in ('xe_memory_linux', 'xe_memory_other'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = ('xe_memory_test.go', 'device_telemetry_test.go')


# The shared writer's row capture and turn fencing have no exported symbols;
# the PostgreSQL proof fixtures exercise them.
SUPPLEMENTAL_CONSUMERS['internal/myce/shared_queue_rows.go'] = (
    'shared_queue_postgres_test.go', 'shared_queue_fencing_test.go')


# Installer manager helpers are private; exercise transaction restoration and
# launchd lifecycle behavior through the existing injected-manager fixtures.
SUPPLEMENTAL_CONSUMERS['internal/myce/install_manager.go'] = (
    'install_matrix_test.go', 'install_launchd_wait_test.go')


# Upload path resolution and the shared member's store inventory (#2144).
for source in ('file_inventory', 'upload_paths'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = (
        'shared_store_paths_test.go', 'file_capacity_test.go', 'files_test.go')


# Detached custody uses shared platform-independent failure/control tests plus
# an opt-in native-manager journey. Fleet policy lives in the normal-path tests.
for source in ('worker_custodian', 'worker_custodian_darwin',
               'worker_custodian_linux', 'worker_custodian_gate',
               'custodian_descendants_darwin', 'custodian_descendants_other'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = (
        'worker_custodian_unit_test.go', 'worker_custodian_test.go')
for source in ('fleet_adoption', 'fleet_handover'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = (
        'fleet_normal_test.go', 'fleet_critical_test.go')


# Warm item transport and checkpoints share queue and dev coverage.
for source in ('warm_piece_checkpoint', 'warm_piece_worker'):
    SUPPLEMENTAL_CONSUMERS[f'internal/myce/{source}.go'] = (
        'warm_pieces_test.go', 'warm_pieces_dev_test.go')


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
    for name in changed:
        if not name.endswith('.go'):
            continue
        path = pathlib.Path(name)
        if (path.parent == pathlib.Path('internal/cli') and path.name != 'release.go') or name == 'cmd/myce/queue_cli.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestScenarioWorker', 'TestCommandFlagSets', 'TestInstalledServiceArgv',
                'TestPauseCLIYieldAttemptFence', 'TestTerminalFindingInWaitAndResult',
                'TestWaitExitsAfterRealParentExit'))
            continue
        if path.parent == pathlib.Path('internal/release') or name == 'internal/cli/release.go':
            packages.setdefault(pathlib.Path('internal/release'), set()).update((
                'TestReleaseVerifiedAssemblySigning', 'TestReleaseBuildProfile', 'TestReleaseSignsDarwinBeforeManifest'))
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestReleaseBuildTargetsList',
                'TestReleaseApproveUsesInstalledAuthorityWithoutReconfiguration',
                'TestReleaseVersionRefusesWrongArtifactProtocolOrTarget'))
            continue
        if name in ('internal/myce/install_workflow.go', 'internal/myce/installed_service.go'):
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestInstallCLIDryRunFakeDetection', 'TestInstallPreservesEveryConfigField',
                'TestDoctorCLIUsesInjectedRunner', 'TestInstalledServiceArgv', 'TestCommandFlagSets'))
            continue
        if name in ('internal/myce/queue_service.go', 'internal/myce/queue_service_shared.go',
                    'internal/myce/queue_startup.go', 'internal/myce/worker_startup.go'):
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestInstalledQueueServiceProcess', 'TestInstalledServiceArgv',
                'TestQueueBindStopIsSuccessful', 'TestJoinCLIUsesDetectedOrExplicitGPU'))
            # Generic Run and Serve names match steady-state runtime tests
            # that never launch either of these foreground entry points.
            packages.setdefault(pathlib.Path('internal/myce'), set()).update((
                'TestWireSchemas', 'TestSharedQueueMemberServiceRemoteAuthority',
                'TestJoinGPUDetection', 'TestJoinDetectionPreservesExplicitOptions',
                'TestJoinMachineDeviceAllowance', 'TestJoinNoGPUOffersCPU'))
            continue
        if name in ('internal/filestore/source.go', 'internal/filestore/source_links.go', 'internal/filestore/identify.go'):
            packages.setdefault(pathlib.Path('internal/filestore'), set()).update((
                'TestProfileSourceExplicitAndStable', 'TestProfileSourceKeepsInTreeSymlinks',
                'TestProfileSourceBoundsBranchingSymlinks'))
            if path.name == 'identify.go':
                packages.setdefault(pathlib.Path('internal/filestore'), set()).add('TestFreezePathVerifiesAndCleansPartialFile')
            packages.setdefault(pathlib.Path('internal/myce'), set()).add('TestJobSourceExtractionAndInputCustody')
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update(('TestProfileSourcePaths', 'TestScenarioWorker'))
            continue
        if name == 'internal/authoring/submission.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestProfilePerItemDev', 'TestProfileLocalSharedInputIdentity',
                'TestProfileUrgencyOverridesFrozenReceipt', 'TestAdapterStrictSelectedEntryAndLiteralArgs',
                'TestProfileImportInterruptedAndRecovered'))
            packages.setdefault(pathlib.Path('internal/authoring'), set()).add('TestProfileOSOnlyPrebuiltError')
            packages.setdefault(pathlib.Path('internal/submission'), set()).add('TestProfileQueueFailurePersistsIntent')
            continue
        if name == 'internal/myce/host_telemetry_capture.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestHostTelemetryInterruptedFinalSample', 'TestHostTelemetryLocalCapture', 'TestHostTelemetryWorkerOnlyCapture'))
            packages.setdefault(pathlib.Path('internal/myce'), set()).update((
                'TestHostTelemetryCaptureLocalProbe', 'TestHostTelemetryCaptureAlignmentAndMissing'))
            continue
        if name == 'internal/myce/extension_skeleton.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).add('TestExtensionInitAndStaticCLI')
            continue
        if name == 'internal/myce/extension_local_workflow.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestExtensionCLIComposition', 'TestExtensionCLIInstalledRootDefault',
                'TestExtensionCLIInstalledPinnedAuthority', 'TestExtensionInitAndStaticCLI'))
            continue
        if name == 'internal/myce/client_submit_files.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).add('TestScenarioWorker')
            packages.setdefault(pathlib.Path('internal/myce'), set()).add('TestStageLocalInputsRejectsEscapingSymlink')
            continue
        if name == 'internal/myce/client_wait_jobs.go':
            packages.setdefault(pathlib.Path('internal/myce'), set()).add('TestWaitJobsRejectsInvalidTLSAuthority')
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestCompletionTimedOutWaitKeepsWake', 'TestWaitActionableBlockerThenQuietSuccess',
                'TestTerminalFindingInWaitAndResult', 'TestScenarioWorker'))
            continue
        if name == 'internal/myce/invite_creation.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestInvitePrintsCommandWithoutCredential', 'TestInviteLANPublisherTrust'))
            continue
        if name == 'internal/myce/client_run_outputs.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestCompletionTimedOutWaitKeepsWake', 'TestRunDevEndToEnd'))
            continue
        if name == 'internal/myce/client_host_maintenance.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestHostMaintenanceCLIAndWaitCustody', 'TestHostMaintenanceBudgetDryRun', 'TestHostMaintenanceInstalledAuthority'))
            packages.setdefault(pathlib.Path('internal/myce'), set()).add('TestHostBudgetSuggestionUsesLiveTermsWithoutChangingPolicy')
            continue
        if name == 'internal/myce/client_local_files.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestFileReleaseCommand', 'TestInstalledClientDevResult'))
            continue
        if name == 'internal/myce/client_logs.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestLogsFollowUsesOnlyJobReadsAndDrainsFinalLogs', 'TestLogsShedRetryAndResume',
                'TestLogsLabelsAttemptsAndEnvironmentFailure', 'TestLogsNoneOperatorOutput', 'TestRunDevEndToEnd'))
            continue
        if name == 'internal/myce/client_result_files.go':
            packages.setdefault(pathlib.Path('internal/myce'), set()).update((
                'TestClientResultFilesStayUnderSelectedRoot', 'TestResultRetryPacingCurrentPressure'))
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestInstalledClientDevResult', 'TestTerminalFindingInWaitAndResult', 'TestScenarioWorker'))
            continue
        if name == 'internal/myce/client_result_recovery.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).add('TestInstalledClientDevResult')
            continue
        if name == 'internal/myce/client_authority.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestCredentialFileDoesNotFallBackToFleetAuthority', 'TestDevSessionAuthorityPrecedence',
                'TestInstalledFleetEnvironmentListsMembers', 'TestOwnerWritesInstalledPinnedAuthority',
                'TestOwnerWritesInstalledQueueEnvironment', 'TestRunInstalledPinnedAuthority',
                'TestSubmitInstalledCredentials', 'TestScenarioWorker'))
            continue
        if path.parent == pathlib.Path('internal/submission'):
            packages.setdefault(pathlib.Path('internal/submission'), set()).update((
                'TestProfileStorageFailureCause', 'TestProfileStorageNamesAuthoredInput',
                'TestProfileQueueFailurePersistsIntent', 'TestProfileSubmissionRejectionCause'))
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestProfileImportInterruptedAndRecovered', 'TestProfilePerItemDev',
                'TestProfileFileCapacityRefusal',
                'TestProfileDevReceiptRecoveryAndWait', 'TestScenarioWorker'))
            continue
        if path.parent == pathlib.Path('internal/skillbundle'):
            packages.setdefault(pathlib.Path('cmd/myce'), set()).add('TestSkillVersionAndReleaseCommandsDoNotRefresh')
        if name in ('internal/myce/dev_command.go', 'internal/myce/client_parent.go'):
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                test for source in ('dev_command_test.go', 'dev_command_ready_test.go',
                                    'dev_command_pty_test.go', 'wait_parent_test.go')
                for test in re.findall(r'^func (Test\w+)\(',
                                       (pathlib.Path('cmd/myce') / source).read_text(), re.M)))
            continue
        if name == 'internal/myce/file_import_client.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).add('TestProfileImportInterruptedAndRecovered')
            continue
        if name == 'internal/myce/enrollment_workflow.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestOneCommandEnrollmentEndToEnd', 'TestEnrollmentDrainHasSeparateInstallBudget',
                'TestInstalledServiceArgv'))
            continue
        if name in ('internal/authoring/resolve.go', 'internal/authoring/source_linkage.go', 'internal/authoring/native_metadata.go'):
            packages.setdefault(pathlib.Path('internal/authoring'), set()).add('TestSpecResolveRejectsEscapingInputMappings')
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestSpecResolveNativeAdapterMetadata', 'TestMachOLinkageResolveAndPortability',
                'TestPortabilityCLIAdapterReadOnly', 'TestPortabilityCLINativeMetadataDoesNotExecute',
                'TestPortabilityCLIRealAPILargeLock', 'TestScenarioWorker'))
            continue
        if name == 'internal/authoring/conversion.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestAdapterConvertNativeStarterAndDogfood', 'TestAdapterConvertQueueReadableInlineLock'))
            continue
        if name == 'internal/authoring/scaffold.go':
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestInitResumableTemplate', 'TestInitWritesOneEntryFromTheLock'))
            continue
        if name == 'internal/authoring/doctor.go':
            packages.setdefault(pathlib.Path('internal/authoring'), set()).update((
                'TestProjectDoctorHolds', 'TestProjectDoctorReviewCapacityRemedy',
                'TestProjectDoctorReviewDiagnosticSecret', 'TestProjectDoctorReviewInvalidAdapterSecret',
                'TestProjectDoctorReviewBadRequestIsConsumerFix'))
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestProjectDoctorHelpDoesNotProbe', 'TestScenarioWorker'))
            continue
        if path.parent == pathlib.Path('internal/authoring'):
            packages.setdefault(pathlib.Path('internal/authoring'), set()).update((
                'TestAdapterQuality', 'TestAdapterDeclaredIsolation', 'TestWallTimeAdapterLowering',
                'TestAdapterNativeRecipeBeforeResultWrapping', 'TestAdapterPlatformNarrowing',
                'TestProfileRequirementReasonsResolveAndAdapterSchema'))
            packages.setdefault(pathlib.Path('cmd/myce'), set()).update((
                'TestAdapterStrictSelectedEntryAndLiteralArgs', 'TestRequirementReasonsRawJobStaleInventory',
                'TestScenarioWorker'))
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
        tests = set()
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
            reference = re.compile(r'\b(?:' + '|'.join(sorted(symbols)) + r')\b')
            for test_file in path.parent.glob('*_test.go'):
                # Split at top-level functions, so a reference selects its test
                # rather than every unrelated test in the same file.
                for block in re.split(r'(?=^func )', test_file.read_text(), flags=re.M):
                    test = re.match(r'func (Test\w+)\(', block)
                    if test and reference.search(block):
                        tests.add(test[1])
        if not tests:
            # Removed implementations/tests have nothing left to execute. Keep
            # surviving symbol consumers above, and still reject unmapped live code.
            if not path.exists():
                continue
            # A benchmark-only test file has no tests to run; vet compiles it.
            if name.endswith('_test.go') and not re.search(r'^func Test\w+\(', path.read_text(), re.M):
                continue
            raise ValueError(f'no related tests for {name}')
        # The reflected Job schema includes nested types across this package.
        # Textual references miss field-only edits and indirect definitions (#413).
        if path.parent == pathlib.Path('internal/myce') and not name.endswith('_test.go'):
            tests.add('TestWireSchemas')
        packages.setdefault(path.parent, set()).update(tests)
    if any(name.startswith(('scripts/gate', '.mycelium/profiles/gate-')) for name in changed):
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
    'internal/statusdoc': ('TestStatusFieldsCurrent',),
    'internal/myce': ('TestScenario', 'TestStatusReadPlanningEquivalence',
                      'TestStatusCompactRetainedEvidence', 'TestStatusPageRendersSnapshot',
                      'TestPersistenceAndAssignmentRedelivery',
                      'TestEntryCoverageResourceFailuresKeepTypeEligible',
                      'TestInventoryObservationRestartAdmission',
                      'TestScarceHostYieldAdvisoryDoesNotMaskMemoryRelease'),
    'cmd/myce': ('TestCompactStatusIsSmallAndKeepsWhatMatters', 'TestStatusFullIDsAndOneBasedAttempts',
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
    try:
        for directory, pattern in with_canaries(select(sys.argv[1])):
            print(f'{directory}\t{pattern}')
    except ValueError as error:
        print(f'quick: {error}; run ./scripts/gate.sh full', file=sys.stderr)
        sys.exit(2)
