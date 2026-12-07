import json
import tempfile
import unittest
from pathlib import Path
from gap_results import compare, key, load_run


class GapResultsTest(unittest.TestCase):
    def test_requires_both_old_and_new_postgres_targets(self):
        b = dict(profile='indexed',domain='olap',suite='micro',rows=10000,
                 workload='count',metric='median_ms',postgresql=1.,tinylamb=100.)
        n = dict(b,postgresql=10.,tinylamb=20.,loss_factor=2.)
        r, = compare([b],[n])
        self.assertFalse(r['passed'])
        n.update(tinylamb=9.,loss_factor=.9)
        r, = compare([b],[n])
        self.assertTrue(r['passed'])
        n.update(postgresql=.1,loss_factor=90.)
        r, = compare([b],[n])
        self.assertFalse(r['passed'])

    def test_missing_or_reversed_throughput_is_not_silently_passed(self):
        b = dict(profile='unindexed',domain='oltp',clients=16,workload='update',
                 metric='tps',postgresql=100.,tinylamb=1.)
        r, = compare([b],[])
        self.assertFalse(r['passed'])
        n = dict(b,tinylamb=20.,loss_factor=5.)
        r, = compare([b],[n])
        self.assertTrue(r['passed'])
        self.assertEqual(r['loss_against_original_pg'],5.)

    def test_mysql_requires_both_references_and_does_not_match_postgres_rows(self):
        b = dict(profile='indexed',domain='olap',suite='micro',rows=10000,
                 workload='exists',metric='median_ms',reference_engine='mysql',
                 mysql=1.,tinylamb=20.)
        n = dict(b,mysql=2.,tinylamb=15.,loss_factor=7.5)
        r,=compare([b],[n])
        self.assertFalse(r['passed'])
        self.assertEqual(r['loss_against_original_reference'],15.)
        self.assertNotIn('loss_against_original_pg',r)
        n.update(tinylamb=9.,loss_factor=4.5)
        self.assertTrue(compare([b],[n])[0]['passed'])
        n.update(reference_engine='postgresql',postgresql=2.)
        self.assertIsNone(compare([b],[n])[0]['after'])

    def test_inclusive_twofold_goal_checks_both_references_and_direction(self):
        before = dict(profile='indexed', domain='olap', suite='micro',
                      rows=10000, workload='count', metric='median_ms',
                      postgresql=1., tinylamb=4.)
        after = dict(before, tinylamb=2., postgresql=1., loss_factor=2.)
        self.assertTrue(compare([before], [after], 2, True)[0]['passed'])
        self.assertFalse(compare([before], [after], 2)[0]['passed'])
        after.update(postgresql=.5, loss_factor=4.)
        self.assertFalse(compare([before], [after], 2, True)[0]['passed'])
        before.update(domain='oltp', clients=16, metric='tps', postgresql=100.)
        after = dict(before, tinylamb=50., postgresql=100., loss_factor=2.)
        self.assertTrue(compare([before], [after], 2, True)[0]['passed'])
        after.update(tinylamb=49., loss_factor=100/49)
        self.assertFalse(compare([before], [after], 2, True)[0]['passed'])
        for bad in (1, float('nan'), float('inf')):
            with self.assertRaises(ValueError): compare([], [], bad)

    def test_protocol_window_mismatch_never_silently_matches(self):
        baseline = dict(profile='unindexed', domain='oltp', clients=16,
                        workload='update', metric='tps', postgresql=100.,
                        tinylamb=1., seconds=60, trials=5, warmup=10,
                        history='fresh')
        same_window = dict(baseline, tinylamb=20., loss_factor=5.,
                           seconds=60.0, warmup=10.0)
        self.assertTrue(compare([baseline], [same_window])[0]['passed'])

        for override in (
            {'seconds': 5},
            {'trials': 3},
            {'warmup': 1},
            {'history': 'continued'},
        ):
            mismatched = dict(same_window, **override)
            result, = compare([baseline], [mismatched])
            self.assertIsNone(result['after'], f'should not match override {override}')
            self.assertFalse(result['passed'])

    def test_olap_repeats_mismatch_does_not_match(self):
        baseline = dict(profile='indexed', domain='olap', suite='micro',
                        rows=10000, workload='count', metric='median_ms',
                        postgresql=1., tinylamb=100.,
                        samples_tinylamb=[100., 100., 100., 100., 100.])
        same_repeats = dict(baseline, tinylamb=5., loss_factor=5.,
                            repeats=5, samples_tinylamb=[5., 5., 5., 5., 5.])
        self.assertTrue(compare([baseline], [same_repeats])[0]['passed'])

        fewer_repeats = dict(baseline, tinylamb=5., loss_factor=5.,
                             repeats=3, samples_tinylamb=[5., 5., 5.])
        result, = compare([baseline], [fewer_repeats])
        self.assertIsNone(result['after'])
        self.assertFalse(result['passed'])

    def test_load_run_attaches_protocol_json_fields(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp)
            records = []
            for engine, tps in (('tinylamb', 20.), ('postgresql', 100.)):
                for trial_id in range(5):
                    records.append(dict(
                        kind='oltp', engine=engine, valid=True,
                        workload='update', clients=16, trial=trial_id,
                        seconds=60, tps=tps, p50_ms=1., p95_ms=2., p99_ms=3.,
                        errors=0))
            (run_dir / 'results.jsonl').write_text(
                '\n'.join(json.dumps(r) for r in records) + '\n')
            (run_dir / 'protocol.json').write_text(json.dumps([
                dict(workload='update', clients=16, seconds=60, warmup=10,
                     trials=5, history='fresh', engines=['tinylamb', 'postgresql'],
                     seed=20261028),
            ]))
            loaded = load_run('unindexed', run_dir)
            tps_row = next(r for r in loaded if r['metric'] == 'tps')
            self.assertEqual(tps_row['seconds'], 60.0)
            self.assertEqual(tps_row['trials'], 5)
            self.assertEqual(tps_row['warmup'], 10)
            self.assertEqual(tps_row['history'], 'fresh')

            short_baseline = dict(
                profile='unindexed', domain='oltp', clients=16,
                workload='update', metric='tps', postgresql=100.,
                tinylamb=1., seconds=5, trials=3, warmup=1, history='fresh')
            self.assertIsNone(compare([short_baseline], loaded)[0]['after'])
            matching_baseline = dict(
                short_baseline, seconds=60, trials=5, warmup=10)
            self.assertTrue(compare([matching_baseline], loaded)[0]['passed'])
            self.assertEqual(key(matching_baseline), key(tps_row))


if __name__ == '__main__': unittest.main()
