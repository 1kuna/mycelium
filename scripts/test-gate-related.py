"""Regression for #139: unmatched prefixes select direct tests, never a package."""
import importlib.util
import os
import pathlib
import subprocess
import tempfile
import unittest

spec = importlib.util.spec_from_file_location('related', pathlib.Path(__file__).with_name('gate-related.py'))
related = importlib.util.module_from_spec(spec)
spec.loader.exec_module(related)


class RelatedTests(unittest.TestCase):
    def test_moving_base_excludes_main_only_changes(self):
        previous = os.getcwd()
        with tempfile.TemporaryDirectory() as directory:
            os.chdir(directory)
            try:
                def git(*args):
                    subprocess.run(['git', *args], check=True, capture_output=True)
                def commit():
                    git('add', '.')
                    git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                        'commit', '-qm', 'fixture')
                git('init', '-q')
                for name in ('changed', 'unrelated', 'local'):
                    pathlib.Path(name + '.go').write_text('package p\nvar value = 1\n')
                    pathlib.Path(name + '_test.go').write_text(
                        f'package p\nfunc Test{name.title()}(t *testing.T) {{}}\n')
                commit()
                git('branch', 'base')
                git('checkout', '-qb', 'topic')
                pathlib.Path('changed.go').write_text('package p\nvar value = 2\n')
                commit()
                git('checkout', 'base')
                pathlib.Path('unrelated.go').write_text('package p\nvar value = 3\n')
                # Main-only dependency changes must not force this PR to full.
                pathlib.Path('go.mod').write_text('module unrelated\n')
                commit()
                git('checkout', 'topic')
                pathlib.Path('local.go').write_text('package p\nvar value = 4\n')
                self.assertEqual(related.select('base'), [
                    ('.', '^(TestChanged|TestLocal)$')])
                # An ancestor still selects the entire requested branch batch.
                self.assertEqual(related.select('HEAD~1'), related.select('base'))
                scenario = pathlib.Path('internal/scenario')
                scenario.mkdir(parents=True)
                (scenario / 'wire.go').write_text('package scenario\n')
                self.assertEqual(related.select('base'), [
                    ('.', '^(TestChanged|TestLocal)$'),
                    ('cmd/myce', '^(TestScenarioWorker)$'),
                    ('internal/myce', '^(TestScenario)$'),
                ])
            finally:
                os.chdir(previous)

    def test_nested_module_selects_its_own_tests(self):
        # scripts/queue-qualify has its own go.mod; gate.sh runs the selected
        # tests inside it, and its dependencies never force a full gate.
        previous = os.getcwd()
        with tempfile.TemporaryDirectory() as directory:
            os.chdir(directory)
            try:
                def git(*args):
                    subprocess.run(['git', *args], check=True, capture_output=True)
                pathlib.Path('go.mod').write_text('module root\n')
                git('init', '-q')
                git('add', '.')
                git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'base')
                tool = pathlib.Path('scripts/tool')
                tool.mkdir(parents=True)
                (tool / 'go.mod').write_text('module root/scripts/tool\nrequire example.com/driver v1.0.0\n')
                (tool / 'go.sum').write_text('example.com/driver v1.0.0 h1:x\n')
                (tool / 'probe.go').write_text('package main\nfunc probe() {}\n')
                (tool / 'probe_test.go').write_text('package main\nfunc TestProbe(t *testing.T) { probe() }\n')
                self.assertEqual(related.select('HEAD'), [('scripts/tool', '^(TestProbe)$')])
            finally:
                os.chdir(previous)

    def test_private_interface_methods_match_the_receiver(self):
        previous = os.getcwd()
        with tempfile.TemporaryDirectory() as directory:
            os.chdir(directory)
            try:
                def git(*args):
                    subprocess.run(['git', *args], check=True, capture_output=True)
                git('init', '-q')
                pathlib.Path('reader.go').write_text(
                    'package p\ntype preservationReader struct{}\n'
                    'func (r *preservationReader) Close() error { return nil }\n')
                pathlib.Path('reader_test.go').write_text(
                    'package p\nfunc TestReader(t *testing.T) { helper(t) }\n')
                pathlib.Path('consumer_test.go').write_text(
                    'package p\nfunc TestReaderConsumer(t *testing.T) { var r preservationReader; r.Close() }\n'
                    'func TestUnrelated(t *testing.T) { file.Close() }\n')
                git('add', '.')
                git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                    'commit', '-qm', 'base')
                # A removed private adapter must not select every io.Closer.
                git('rm', 'reader.go', 'reader_test.go')
                self.assertEqual(related.select('HEAD'), [('.', '^(TestReaderConsumer)$')])
            finally:
                os.chdir(previous)

    def test_worker_run_matches_worker_instead_of_subtests(self):
        diff = '@@ -9 +9 @@ func (w Worker) Run(ctx context.Context) error {'
        self.assertEqual(related.changed_symbols(diff), {'Worker'})

    def test_example_only_changes_select_direct_readers(self):
        previous = os.getcwd()
        with tempfile.TemporaryDirectory() as directory:
            os.chdir(directory)
            try:
                def git(*args):
                    subprocess.run(['git', *args], check=True, capture_output=True)
                root = pathlib.Path('internal/myce')
                root.mkdir(parents=True)
                example = pathlib.Path('docs/examples/sim-server-entries.yaml')
                example.parent.mkdir(parents=True)
                example.write_text('allowed_machines: [placeholder]\n')
                (root / 'server_entries_test.go').write_text(
                    'package p\nfunc TestEntrySimDryExample(t *testing.T) {\n'
                    '  os.ReadFile("../../docs/examples/sim-server-entries.yaml")\n}\n'
                    'func TestUnrelatedEntry(t *testing.T) {}\n'
                    'func TestNewExample(t *testing.T) {\n'
                    '  os.ReadFile("../../docs/examples/new.yaml")\n}\n')
                git('init', '-q')
                git('add', '.')
                git('-c', 'user.name=Fixture', '-c', 'user.email=fixture-noreply@example.invalid', 'commit', '-qm', 'base')
                example.write_text('platforms: [cuda]\n')
                self.assertEqual(related.select('HEAD'), [
                    ('internal/myce', '^(TestEntrySimDryExample)$')])
                git('restore', str(example))
                # New untracked examples need the same coverage as edits.
                example.with_name('new.yaml').write_text('platforms: [cpu]\n')
                self.assertEqual(related.select('HEAD'), [
                    ('internal/myce', '^(TestNewExample)$')])
                example.with_name('new.yaml').unlink()
                # Unrelated prose must not expand to the whole package.
                pathlib.Path('docs/guide.md').write_text('Guide\n')
                self.assertEqual(related.select('HEAD'), [])
            finally:
                os.chdir(previous)

    def test_wire_schema_for_field_and_nested_type_edits(self):
        previous = os.getcwd()
        with tempfile.TemporaryDirectory() as directory:
            os.chdir(directory)
            try:
                def git(*args):
                    subprocess.run(['git', *args], check=True, capture_output=True)
                root = pathlib.Path('internal/myce')
                root.mkdir(parents=True)
                git('init', '-q')
                (root / 'types.go').write_text('package p\ntype Job struct {\n\tValue int\n}\n')
                (root / 'types_test.go').write_text('package p\nfunc TestTypes(t *testing.T) {}\n')
                (root / 'nested.go').write_text('package p\ntype Nested struct {\n\tCount int\n}\n')
                (root / 'nested_test.go').write_text('package p\nfunc TestNested(t *testing.T) {}\n')
                # The public test calls a helper; it never names Job or Nested.
                (root / 'wire_schema_test.go').write_text('package p\nfunc TestWireSchemas(t *testing.T) { generatedSchema(t) }\n')
                git('add', '.')
                git('-c', 'user.name=Fixture', '-c', 'user.email=fixture-noreply@example.invalid', 'commit', '-qm', 'base')
                (root / 'types.go').write_text('package p\ntype Job struct {\n\tValue string\n}\n')
                self.assertEqual(related.select('HEAD'), [('internal/myce', '^(TestTypes|TestWireSchemas)$')])
                git('restore', 'internal/myce/types.go')
                (root / 'nested.go').write_text('package p\ntype Nested struct {\n\tCount string\n}\n')
                self.assertEqual(related.select('HEAD'), [('internal/myce', '^(TestNested|TestWireSchemas)$')])
            finally:
                os.chdir(previous)

    def test_private_helpers_include_unchanged_consumers(self):
        previous = os.getcwd()
        with tempfile.TemporaryDirectory() as directory:
            os.chdir(directory)
            try:
                def git(*args):
                    subprocess.run(['git', *args], check=True, capture_output=True)
                root = pathlib.Path('internal/myce')
                root.mkdir(parents=True)
                git('init', '-q')
                # #490 changed private peak/complete; neither is an exported
                # symbol, and the consumers call helpers rather than name them.
                for source, method in [('attempt_memory', 'peak'), ('queue', 'complete')]:
                    (root / f'{source}.go').write_text(f'package p\nfunc (q *Queue) {method}() int {{ return 1 }}\n')
                    (root / f'{source}_test.go').write_text(f'package p\nfunc Test{source.title().replace("_", "")}(t *testing.T) {{}}\n')
                (root / 'process_memory_test.go').write_text('package p\nfunc TestAttemptMemoryEventCountsPersist(t *testing.T) { helper(t) }\n')
                (root / 'attempt_memory_facts_test.go').write_text('package p\nfunc TestAttemptMemoryFactsAcceptedGET(t *testing.T) { helper(t) }\n')
                (root / 'unrelated_test.go').write_text('package p\nfunc TestUnrelated(t *testing.T) {}\n')
                (root / 'host_backfill_cost_test.go').write_text(
                    'package p\nfunc hostBackfillLoadFixture() int { return 1 }\n')
                (root / 'checkin_candidate_cost_test.go').write_text(
                    'package p\nfunc TestCandidateCostPlacementEquivalence(t *testing.T) { helper(t) }\n')
                for platform in ('darwin', 'linux', 'other'):
                    (root / f'model_snapshots_clone_{platform}_test.go').write_text(
                        'package p\nfunc assertSharedFileClone() int { return 1 }\n')
                (root / 'model_snapshots_test.go').write_text(
                    'package p\nfunc TestModelSnapshotSameVolumeClonesAndIgnoresSourceWrites(t *testing.T) { helper(t) }\n')
                git('add', '.')
                git('-c', 'user.name=Fixture', '-c', 'user.email=fixture-noreply@example.invalid', 'commit', '-qm', 'base')
                for source, method in [('attempt_memory', 'peak'), ('queue', 'complete')]:
                    (root / f'{source}.go').write_text(f'package p\nfunc (q *Queue) {method}() int {{ return 2 }}\n')
                    selected = related.select('HEAD')
                    self.assertEqual(len(selected), 1)
                    self.assertIn('TestAttemptMemoryEventCountsPersist', selected[0][1])
                    self.assertIn('TestAttemptMemoryFactsAcceptedGET', selected[0][1])
                    self.assertNotIn('TestUnrelated', selected[0][1])
                    git('restore', f'internal/myce/{source}.go')
                # Benchmark-only fixture edits still select bounded planner
                # correctness coverage rather than refusing or selecting all.
                (root / 'host_backfill_cost_test.go').write_text(
                    'package p\nfunc hostBackfillLoadFixture() int { return 2 }\n')
                self.assertEqual(related.select('HEAD'), [
                    ('internal/myce', '^(TestCandidateCostPlacementEquivalence)$')])
                git('restore', 'internal/myce/host_backfill_cost_test.go')
                for platform in ('darwin', 'linux', 'other'):
                    helper = root / f'model_snapshots_clone_{platform}_test.go'
                    helper.write_text('package p\nfunc assertSharedFileClone() int { return 2 }\n')
                    self.assertEqual(related.select('HEAD'), [
                        ('internal/myce', '^(TestModelSnapshotSameVolumeClonesAndIgnoresSourceWrites)$')])
                    git('restore', str(helper))
            finally:
                os.chdir(previous)

    def test_removed_feature_keeps_surviving_consumers(self):
        previous = os.getcwd()
        with tempfile.TemporaryDirectory() as directory:
            os.chdir(directory)
            try:
                def git(*args):
                    subprocess.run(['git', *args], check=True, capture_output=True)
                git('init', '-q')
                pathlib.Path('feature.go').write_text('package p\nfunc Feature() {}\n')
                pathlib.Path('feature_test.go').write_text('package p\nfunc TestFeature(t *testing.T) { Feature() }\n')
                pathlib.Path('consumer_test.go').write_text('package p\nfunc TestConsumer(t *testing.T) { Feature() }\nfunc TestUnrelated(t *testing.T) {}\n')
                git('add', '.')
                git('-c', 'user.name=Fixture', '-c', 'user.email=fixture-noreply@example.invalid', 'commit', '-qm', 'base')
                git('rm', 'feature.go', 'feature_test.go')
                self.assertEqual(related.select('HEAD'), [('.', '^(TestConsumer)$')])
                git('rm', 'consumer_test.go')
                self.assertEqual(related.select('HEAD'), [])
            finally:
                os.chdir(previous)

    def test_selection_and_explicit_full(self):
        previous = os.getcwd()
        with tempfile.TemporaryDirectory() as directory:
            os.chdir(directory)
            try:
                def git(*args):
                    subprocess.run(['git', *args], check=True, capture_output=True)
                def write(name, text):
                    pathlib.Path(name).write_text(text)
                git('init', '-q')
                write('cache.go', 'package p\nfunc DiskUsage() int { return 1 }\n')
                write('cache_test.go', 'package p\nfunc TestCache(t *testing.T) {}\n')
                write('other_test.go', 'package p\nfunc TestRelated(t *testing.T) { DiskUsage() }\nfunc TestUnrelated(t *testing.T) {}\n')
                git('add', '.')
                git('-c', 'user.name=Fixture', '-c', 'user.email=fixture-noreply@example.invalid', 'commit', '-qm', 'base')
                write('cache.go', 'package p\nfunc DiskUsage() int { return 2 }\n')
                self.assertEqual(related.select('HEAD'), [('.', '^(TestCache|TestRelated)$')])
                # The incident: implementation filename has no matching test file.
                git('mv', 'cache.go', 'accounting.go')
                self.assertEqual(related.select('HEAD'), [('.', '^(TestCache|TestRelated)$')])
                git('add', '.')
                git('-c', 'user.name=Fixture', '-c', 'user.email=fixture-noreply@example.invalid', 'commit', '-qm', 'rename')
                write('accounting.go', 'package p\nfunc DiskUsage() int { return 3 }\n')
                self.assertEqual(related.select('HEAD'), [('.', '^(TestRelated)$')])
                git('reset', '--hard', '-q', 'HEAD')
                # A field-only edit still selects direct field references,
                # even when those tests live in a differently named file.
                write('types.go', 'package p\ntype Snapshot struct {\n\tValue int\n}\n')
                write('status_test.go', 'package p\nfunc TestStatus(t *testing.T) { var s Snapshot; _ = s.Value }\nfunc TestOtherSnapshot(t *testing.T) { var s Snapshot }\n')
                git('add', '.')
                git('-c', 'user.name=Fixture', '-c', 'user.email=fixture-noreply@example.invalid', 'commit', '-qm', 'status')
                write('types.go', 'package p\ntype Snapshot struct {\n\tValue string\n}\n')
                self.assertEqual(related.select('HEAD'), [('.', '^(TestStatus)$')])
                git('reset', '--hard', '-q', 'HEAD')
                write('unmapped.go', 'package p\nfunc hidden() {}\n')
                with self.assertRaisesRegex(ValueError, 'no related tests'):
                    related.select('HEAD')
                pathlib.Path('unmapped.go').unlink()
                write('go.mod', 'module example.invalid/p\n')
                git('add', 'go.mod')
                with self.assertRaisesRegex(ValueError, 'module dependencies'):
                    related.select('HEAD')
            finally:
                os.chdir(previous)

    def test_canaries_merge_into_selection_and_keep_smoke(self):
        previous = os.getcwd()
        with tempfile.TemporaryDirectory() as directory:
            os.chdir(directory)
            try:
                os.makedirs('internal/myce')
                os.makedirs('cmd/myce')
                canaries = {'internal/myce': ('TestDigest',), 'cmd/myce': ('TestRender',),
                            'absent': ('TestGone',)}
                self.assertEqual(related.with_canaries(
                    [('internal/myce', '^(TestChanged|TestDigest)$')], canaries), [
                    ('cmd/myce', '^(TestRender)$'),
                    ('internal/myce', '^(TestChanged|TestDigest)$')])
                # A docs-only change still runs the standalone smoke beside them.
                self.assertEqual(related.with_canaries([], canaries), [
                    ('cmd/myce', '^(TestDevStandaloneSmoke|TestRender)$'),
                    ('internal/myce', '^(TestDigest)$')])
            finally:
                os.chdir(previous)

    def test_skill_and_python_client_changes_select_the_skill_contract(self):
        previous = os.getcwd()
        with tempfile.TemporaryDirectory() as directory:
            os.chdir(directory)
            try:
                def git(*args):
                    subprocess.run(['git', *args], check=True, capture_output=True)
                for name in ('skills/mycelium/SKILL.md', 'clients/python/src/mycelium/client.py', 'docs/x.md'):
                    pathlib.Path(name).parent.mkdir(parents=True, exist_ok=True)
                    pathlib.Path(name).write_text('base\n')
                git('init', '-q')
                git('add', '.')
                git('-c', 'user.name=Fixture', '-c', 'user.email=fixture-noreply@example.invalid', 'commit', '-qm', 'base')
                pathlib.Path('docs/x.md').write_text('edit\n')
                self.assertEqual(related.select('HEAD'), [])
                for name in ('skills/mycelium/SKILL.md', 'clients/python/src/mycelium/client.py'):
                    pathlib.Path(name).write_text('edit\n')
                    self.assertEqual(related.select('HEAD'), [related.PYTHON_CLIENT], name)
                    git('checkout', '--', name)
                # Canaries keep the Go smoke and pass the non-Go entry through.
                os.makedirs('cmd/myce')
                self.assertEqual(related.with_canaries([related.PYTHON_CLIENT], {}), [
                    ('cmd/myce', '^(TestDevStandaloneSmoke)$'), related.PYTHON_CLIENT])
            finally:
                os.chdir(previous)

    def test_python_client_contract_test_exists(self):
        root = pathlib.Path(__file__).resolve().parent.parent
        module, cls, test = related.PYTHON_CLIENT[1].split('.')
        source = (root / 'clients/python/tests' / (module + '.py')).read_text()
        self.assertRegex(source, rf'(?ms)^class {cls}\b.*^    def {test}\(self\)')

    def test_canaries_name_existing_tests(self):
        # A renamed or deleted canary would silently match nothing under -run.
        root = pathlib.Path(__file__).resolve().parent.parent
        for directory, tests in related.CANARIES.items():
            source = ''.join(path.read_text() for path in (root / directory).glob('*_test.go'))
            for test in tests:
                self.assertRegex(source, rf'(?m)^func {test}\(t \*testing\.T\)', f'{directory} {test}')


if __name__ == '__main__':
    unittest.main()
