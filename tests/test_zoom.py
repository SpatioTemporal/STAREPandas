"""Tests for the fine-resolution analysis functions (``starepandas.zoom``)
and the parallel chunk reader behind the high-resolution demo.

Everything is synthetic: points around Virginia are given STARE indices the
way the ingest does (full-precision location, a level in the low bits), so
no store or catalog is needed.
"""

import numpy as np
import pandas as pd
import pystare
import pytest
import shapely

from starepandas import zoom
from starepandas.demo_lib import LocalStarePodsDemo, read_chunks
from starepandas.staredataframe import (
    MAX_PARTITION_LEVEL, chunk_filename, podcode_prefix_length, sid_to_podcode,
)

BOX = shapely.geometry.box(-79.0, 37.0, -77.0, 38.5)      # inside Virginia
T0 = pd.Timestamp('2025-01-06 17:50:00')


def points(n=400, level=11, seed=0, box=BOX):
    """Random points in ``box`` with indices at ``level``."""
    rng = np.random.default_rng(seed)
    x0, y0, x1, y1 = box.bounds
    lon = rng.uniform(x0, x1, n)
    lat = rng.uniform(y0, y1, n)
    return lat, lon, np.asarray(pystare.from_latlon(lat, lon, level), dtype=np.int64)


def elements(dataset, granule, minutes, value=250.0, n=300, level=11, seed=0, box=BOX):
    lat, lon, sids = points(n, level, seed, box)
    return pd.DataFrame({
        'lat': lat, 'lon': lon, 'sids': sids,
        'timestamp': T0 + pd.Timedelta(minutes=minutes) + pd.to_timedelta(np.arange(n), unit='ms'),
        'Tc1': value + np.linspace(0, 5, n),
        'Dataset': dataset, 'granule': granule,
    })


# ── trixel_at_level / index_level / own_trixel ─────────────────────────────

def test_partition_level_trixel_is_the_pod():
    _, _, sids = points()
    pods = zoom.trixel_at_level(sids, MAX_PARTITION_LEVEL)
    codes = {sid_to_podcode(int(p)) for p in pods}
    assert all(len(c) == podcode_prefix_length(MAX_PARTITION_LEVEL) for c in codes)
    assert set(zoom.index_level(pods)) == {MAX_PARTITION_LEVEL}


@pytest.mark.parametrize('level', [4, 8, 10, 11])
def test_trixel_at_level_matches_the_bit_layout(level):
    _, _, sids = points()
    shift = 5 + 2 * (27 - level)
    expected = ((sids >> shift) << shift) | level
    assert np.array_equal(zoom.trixel_at_level(sids, level), expected)


def test_a_finer_trixel_nests_in_the_coarser_one():
    _, _, sids = points()
    fine = zoom.trixel_at_level(sids, 10)
    assert np.array_equal(zoom.trixel_at_level(fine, 6), zoom.trixel_at_level(sids, 6))


def test_trixel_at_level_keeps_the_location():
    lat, lon, sids = points(level=27)
    t_lat, t_lon = pystare.to_latlon(zoom.trixel_at_level(sids, 10))
    t_lon = np.where(t_lon > 180, t_lon - 360, t_lon)
    # a QL10 trixel is ~10 km: its reference point is within a fraction of a degree
    assert np.abs(t_lat - lat).max() < 0.2 and np.abs(t_lon - lon).max() < 0.2


@pytest.mark.parametrize('bad', [-1, 28])
def test_level_out_of_range_raises(bad):
    with pytest.raises(ValueError):
        zoom.trixel_at_level([1], bad)


@pytest.mark.parametrize('bad', [10.0, '10', True, None])
def test_level_must_be_an_integer(bad):
    with pytest.raises(TypeError):
        zoom.trixel_at_level([1], bad)


def test_empty_input_gives_empty_output():
    assert zoom.trixel_at_level([], 10).size == 0
    assert zoom.own_trixel([]).size == 0
    assert zoom.in_cover([], [1]).size == 0


def test_own_trixel_keeps_each_index_level():
    _, _, fine = points(50, level=11)
    _, _, coarse = points(50, level=8, seed=1)
    own = zoom.own_trixel(np.r_[fine, coarse])
    assert list(zoom.index_level(own)) == [11] * 50 + [8] * 50
    assert np.array_equal(own[50:], zoom.trixel_at_level(coarse, 8))


# ── region_cover / cover_trixels / in_cover ────────────────────────────────

def test_region_cover_accepts_polygon_and_multipolygon():
    other = shapely.geometry.box(-82.0, 36.6, -81.0, 37.2)
    one = zoom.region_cover(BOX, 8)
    both = zoom.region_cover(shapely.geometry.MultiPolygon([BOX, other]), 8)
    assert len(one) and set(one) <= set(both) and len(both) > len(one)
    assert list(one) == sorted(set(one))


def test_region_cover_rejects_other_geometries():
    with pytest.raises(TypeError):
        zoom.region_cover(shapely.geometry.Point(-77, 38), 8)


def test_cover_gets_finer_and_larger_with_level():
    sizes = [len(zoom.region_cover(BOX, level)) for level in (5, 7, 9)]
    assert sizes == sorted(sizes) and sizes[0] < sizes[-1]


def test_cover_trixels_are_all_at_the_requested_level():
    cover = zoom.region_cover(BOX, 10)                  # mixes levels
    assert len(set(zoom.index_level(cover))) > 1
    for level in (7, 9, 10):
        trixels = zoom.cover_trixels(cover, level)
        assert set(zoom.index_level(trixels)) == {level}
        assert len(trixels) == len(set(trixels))


def test_cover_trixels_expands_a_coarse_trixel_into_all_descendants():
    _, _, sids = points(1)
    parent = zoom.trixel_at_level(sids, 6)
    children = zoom.cover_trixels(parent, 8)
    assert len(children) == 4 ** 2
    assert set(zoom.trixel_at_level(children, 6)) == set(parent)


def test_cover_trixels_agrees_across_levels():
    cover = zoom.region_cover(BOX, 10)
    fine = zoom.cover_trixels(cover, 10)
    assert set(zoom.trixel_at_level(fine, 8)) == set(zoom.cover_trixels(cover, 8))


def test_in_cover_never_misses_a_point_inside_the_region():
    cover = zoom.region_cover(BOX, 9)
    lat, lon, sids = points(500, box=shapely.geometry.box(-80.5, 36.0, -75.5, 39.5))
    inside = shapely.contains_xy(BOX, lon, lat)
    flagged = zoom.in_cover(sids, cover)
    assert inside.sum() > 0 and flagged[inside].all()
    assert not flagged.all()                        # far points are excluded
    assert not zoom.in_cover(sids, []).any()


def test_in_cover_matches_membership_in_the_cover_trixels():
    cover = zoom.region_cover(BOX, 9)
    _, _, sids = points(500, box=shapely.geometry.box(-80.5, 36.0, -75.5, 39.5))
    trixels = set(zoom.cover_trixels(cover, 9))
    expected = np.array([t in trixels for t in zoom.trixel_at_level(sids, 9)])
    assert np.array_equal(zoom.in_cover(sids, cover), expected)


# ── trixel_stats / matchup / zoom_ladder ───────────────────────────────────

def test_trixel_stats_counts_and_averages():
    frame = elements('GMI_S1', 'g', 0)
    stats = zoom.trixel_stats(frame, 8, 'Tc1')
    assert stats['n'].sum() == len(frame)
    trixel = stats.index[0]
    members = frame[zoom.trixel_at_level(frame['sids'], 8) == trixel]
    assert stats.loc[trixel, 'mean'] == pytest.approx(members['Tc1'].mean())
    assert stats.loc[trixel, 'time'] == members['timestamp'].mean()
    assert set(zoom.index_level(stats.index.to_numpy())) == {8}


def test_trixel_stats_leaves_out_missing_values():
    frame = elements('GMI_S1', 'g', 0)
    frame.loc[::2, 'Tc1'] = np.nan
    assert zoom.trixel_stats(frame, 8, 'Tc1')['n'].sum() == len(frame) // 2
    assert zoom.trixel_stats(frame, 8)['n'].sum() == len(frame)     # counting only


def test_trixel_stats_needs_its_columns():
    with pytest.raises(KeyError):
        zoom.trixel_stats(elements('GMI_S1', 'g', 0), 8, 'missing')


def test_matchup_keeps_only_shared_trixels():
    west = shapely.geometry.box(-79.0, 37.0, -78.0, 38.5)
    a = elements('AMSR2_S5', 'a', 0, value=260.0)
    b = elements('GMI_S1', 'b', 4, value=258.0, seed=1, box=west)
    matched = zoom.matchup(a, b, 8, 'Tc1')
    in_a = set(zoom.trixel_at_level(a['sids'], 8))
    in_b = set(zoom.trixel_at_level(b['sids'], 8))
    assert set(matched.index) == in_a & in_b and len(matched) < len(in_a)
    assert matched['difference'].mean() == pytest.approx(2.0, abs=1.5)
    assert matched['minutes_apart'].median() == pytest.approx(4.0, abs=0.1)


def test_matchup_summary_values():
    a = elements('AMSR2_S5', 'a', 0)
    matched = zoom.matchup(a, a.assign(Tc1=a['Tc1'] - 1.5), 9, 'Tc1')
    summary = zoom.matchup_summary(matched)
    assert summary['trixels'] == len(matched) > 3
    assert summary['correlation'] == pytest.approx(1.0)
    assert summary['mean_difference'] == pytest.approx(1.5)
    assert summary['sd_difference'] == pytest.approx(0.0, abs=1e-9)
    assert summary['median_minutes_apart'] == pytest.approx(0.0)
    uneven = matched.assign(minutes_apart=[-9.0] + [1.0] * (len(matched) - 1))
    assert (zoom.matchup_summary(uneven, time_apart='average')['average_minutes_apart']
            == pytest.approx((9.0 + len(matched) - 1) / len(matched)))
    assert zoom.matchup_summary(uneven)['median_minutes_apart'] == pytest.approx(1.0)
    with pytest.raises(ValueError):
        zoom.matchup_summary(matched, time_apart='mode')


def test_matchup_summary_of_too_few_trixels_has_no_correlation():
    a = elements('AMSR2_S5', 'a', 0)
    summary = zoom.matchup_summary(zoom.matchup(a, a, MAX_PARTITION_LEVEL, 'Tc1'))
    assert summary['trixels'] <= 2 and np.isnan(summary['correlation'])
    empty = zoom.matchup_summary(zoom.matchup(a, a, 8, 'Tc1').iloc[:0])
    assert empty['trixels'] == 0 and np.isnan(empty['mean_difference'])


def test_zoom_ladder_grows_with_level_and_bounds_the_shared_count():
    frames = {'A': elements('AMSR2_S5', 'a', 0, n=600),
              'G': elements('GMI_S1', 'g', 4, n=200, seed=1)}
    ladder = zoom.zoom_ladder(frames, [4, 6, 8, 10])
    assert list(ladder['level']) == [4, 6, 8, 10]
    assert list(ladder['scale_km']) == [640.0, 160.0, 40.0, 10.0]
    for label in frames:
        counts = list(ladder[f'{label} trixels'])
        assert counts == sorted(counts)
    assert (ladder['shared'] <= ladder[['A trixels', 'G trixels']].min(axis=1)).all()
    assert ladder['A per trixel'].iloc[0] > ladder['A per trixel'].iloc[-1]


# ── element_catalog / trixel_conjunctions ──────────────────────────────────

def test_element_catalog_is_a_temporal_catalog_at_the_fine_level():
    frame = pd.concat([elements('GMI_S1', 'g', 0), elements('AMSR2_S1', 'a', 5, seed=1)])
    catalog = zoom.element_catalog(frame, 8)
    assert {'podcode', 'Dataset', 't_start', 't_end', 'trixel', 'granule'} <= set(catalog.columns)
    assert set(catalog['podcode'].map(len)) == {podcode_prefix_length(8)}
    assert (catalog['t_start'] <= catalog['t_end']).all()
    assert not catalog.duplicated(['trixel', 'Dataset', 'granule']).any()
    row = catalog.iloc[0]
    members = frame[(zoom.trixel_at_level(frame['sids'], 8) == row['trixel'])
                    & (frame['Dataset'] == row['Dataset'])]
    assert row['t_start'] == members['timestamp'].min()
    assert row['t_end'] == members['timestamp'].max()


def test_element_catalog_needs_dataset_first():
    with pytest.raises(ValueError):
        zoom.element_catalog(elements('GMI_S1', 'g', 0), 8, swath=('granule', 'Dataset'))


def one_trixel(dataset, granule, minutes, sid):
    return pd.DataFrame({'sids': [sid], 'Dataset': [dataset], 'granule': [granule],
                         'timestamp': [T0 + pd.Timedelta(minutes=minutes)]})


def test_conjunctions_count_instruments_within_the_window():
    _, _, sids = points(3, seed=5)
    near, late, alone = (int(s) for s in sids)
    assert len(set(zoom.trixel_at_level(sids, 10))) == 3
    frame = pd.concat([
        # three instruments within 10 minutes → 3
        one_trixel('AMSR2_S1', 'a', 0, near), one_trixel('GMI_S1', 'g', 4, near),
        one_trixel('ATMS_S1', 't', 9, near),
        # the third arrives 40 minutes after the second → only 2 together
        one_trixel('AMSR2_S1', 'a', 0, late), one_trixel('GMI_S1', 'g', 4, late),
        one_trixel('ATMS_S1', 't', 44, late),
        # one instrument only → 1
        one_trixel('GMI_S1', 'g', 4, alone),
    ], ignore_index=True)
    counts = zoom.trixel_conjunctions(frame, 10, pd.Timedelta(minutes=10))
    trixel = lambda s: int(zoom.trixel_at_level([s], 10)[0])
    assert counts.loc[trixel(near)] == 3
    assert counts.loc[trixel(late)] == 2
    assert counts.loc[trixel(alone)] == 1
    assert counts.name == 'instruments' and len(counts) == 3


def test_two_scan_groups_of_one_instrument_are_one_instrument():
    _, _, sids = points(1, seed=7)
    sid = int(sids[0])
    frame = pd.concat([one_trixel('GMI_S1', 'g', 0, sid), one_trixel('GMI_S2', 'g', 1, sid)],
                      ignore_index=True)
    assert list(zoom.trixel_conjunctions(frame, 10, pd.Timedelta(minutes=10))) == [1]


def test_conjunctions_merge_as_the_level_coarsens():
    a = elements('AMSR2_S1', 'a', 0, n=200)
    g = elements('GMI_S1', 'g', 4, n=200, seed=1)
    frame = pd.concat([a, g], ignore_index=True)
    dt = pd.Timedelta(minutes=10)
    share = [(zoom.trixel_conjunctions(frame, level, dt) >= 2).mean() for level in (11, 8, 5)]
    assert share == sorted(share) and share[-1] == 1.0


# ── read_chunks ────────────────────────────────────────────────────────────

def write_chunks(tmp_path):
    rows = []
    for k, (dataset, granule) in enumerate([('GMI_S1', '1C.GPM.GMI.X.20250106-S1.000001.V07B'),
                                            ('AMSR2_S5', '1C.GCOMW1.AMSR2.X.20250106-S1.000002.V07A'),
                                            ('GMI_S1', '1C.GPM.GMI.X.20250106-S2.000003.V07B')]):
        frame = elements(dataset, granule, k, n=20 + k, seed=k).drop(columns=['Dataset', 'granule'])
        frame['__row_positions__'] = np.arange(len(frame))
        if dataset == 'AMSR2_S5':
            frame = frame.drop(columns='lat')
        path = tmp_path / chunk_filename('q111333', granule, dataset)
        frame.to_parquet(path)
        rows.append({'group_path': str(path), 'Dataset': dataset})
    return pd.DataFrame(rows)


def test_read_chunks_keeps_each_elements_origin(tmp_path):
    rows = write_chunks(tmp_path)
    out = read_chunks(rows, max_workers=2)
    assert len(out) == 20 + 21 + 22
    assert '__row_positions__' not in out.columns
    assert set(out['podcode']) == {'q111333'}
    assert out.groupby('chunk').size().tolist() == [20, 21, 22]
    assert out.groupby('granule')['Dataset'].first().tolist() == ['AMSR2_S5', 'GMI_S1', 'GMI_S1']
    assert out['granule'].nunique() == 3


def test_read_chunks_projects_columns_and_skips_absent_ones(tmp_path):
    rows = write_chunks(tmp_path)
    out = read_chunks(rows, columns=['lat', 'sids', 'timestamp'])
    assert set(out.columns) == {'lat', 'sids', 'timestamp', 'Dataset', 'granule', 'podcode', 'chunk'}
    assert out.loc[out['Dataset'] == 'AMSR2_S5', 'lat'].isna().all()      # that chunk has no lat
    assert out['sids'].notna().all()


def test_read_chunks_of_nothing_is_an_empty_frame():
    assert read_chunks(pd.DataFrame(columns=['group_path', 'Dataset'])).empty


def test_read_chunks_rejects_zero_workers(tmp_path):
    with pytest.raises(ValueError):
        read_chunks(write_chunks(tmp_path), max_workers=0)


def test_local_demo_reads_chunks_through_the_same_reader(tmp_path):
    rows = write_chunks(tmp_path)
    demo = LocalStarePodsDemo(local_root=str(tmp_path))
    assert len(demo.read_chunks(rows, columns=['sids'])) == 63
