"""Tests for the high-resolution demo's figures (``starepandas.zoom_plots``).

The figures are checked for what they claim to draw — panel counts, titles
that carry the generated numbers, legends — on small synthetic frames.
"""

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pystare
import pytest
import shapely

from starepandas import zoom
from starepandas import zoom_plots as zp
from starepandas.demo_plots import pod_trixels, sid_trixels
from starepandas.staredataframe import podcode_to_sid

REGION = shapely.geometry.box(-79.0, 37.0, -77.0, 38.5)
POINT = (-77.04, 38.9)
T0 = pd.Timestamp('2025-01-06 17:50:00')


def elements(dataset, minutes, level=11, n=400, seed=0, value=255.0):
    rng = np.random.default_rng(seed)
    lon = rng.uniform(-79.0, -77.0, n)
    lat = rng.uniform(37.0, 38.5, n)
    return pd.DataFrame({
        'lat': lat, 'lon': lon,
        'sids': np.asarray(pystare.from_latlon(lat, lon, level), dtype=np.int64),
        'timestamp': T0 + pd.Timedelta(minutes=minutes),
        'Tc1': value + 10 * (lat - 37.0),
        'Dataset': dataset, 'granule': f'granule-{dataset}',
    })


@pytest.fixture(autouse=True)
def close_figures():
    yield
    plt.close('all')


def map_axes(fig):
    return [ax for ax in fig.axes if hasattr(ax, 'set_extent')]


def test_sid_trixels_generalizes_pod_trixels():
    pods = ['q111332', 'q111333']
    by_code = pod_trixels(pods)
    by_sid = sid_trixels([podcode_to_sid(p) for p in pods])
    assert len(by_sid) == 2
    assert all(a.equals(b) for a, b in zip(by_code, by_sid))


def test_sid_trixels_get_smaller_with_level():
    sid = int(pystare.from_latlon(np.array([38.0]), np.array([-78.0]), 27)[0])
    areas = [sid_trixels(zoom.trixel_at_level([sid], level)).iloc[0].area for level in (6, 8, 10)]
    assert areas[0] > areas[1] > areas[2]
    assert areas[0] / areas[1] == pytest.approx(16, rel=0.25)       # two levels: 4 × 4


def test_level_label_names_level_and_scale():
    assert zp.level_label(10) == 'QL10 (≈ 10 km)'


def test_cover_levels_draws_one_panel_per_level_with_its_count():
    fig = zp.plot_cover_levels(REGION, [5, 7, 9], 'the box', POINT, 'the point')
    axes = map_axes(fig)
    assert len(axes) == 3
    for ax, level in zip(axes, (5, 7, 9)):
        assert ax.get_title() == f"STARE cover at QL{level}"
        corner = ' '.join(t.get_text() for t in ax.texts)
        assert f"QL{level} ≈ {pystare.spatial_scale_km(level):.0f} km" in corner
        assert f"{len(zoom.region_cover(REGION, level)):,} trixels" in corner
    labels = [t.get_text() for t in fig.legends[0].get_texts()]
    assert labels == ['STARE cover', 'the box', 'the point']


def test_trixel_conjunctions_figure_lists_only_the_counts_present():
    frame = pd.concat([elements('AMSR2_S1', 0), elements('GMI_S1', 4, seed=1)], ignore_index=True)
    counts = zoom.trixel_conjunctions(frame, 8, pd.Timedelta(minutes=10))
    fig = zp.plot_trixel_conjunctions({'first': counts, 'second': counts.iloc[:0]}, 8,
                                      REGION, 'the box')
    axes = map_axes(fig)
    assert [ax.get_title() for ax in axes] == ['first', 'second']
    assert not fig.legends and axes[1].get_legend() is None
    labels = [t.get_text() for t in axes[0].get_legend().get_texts()]
    assert labels[0] == '2 instruments' and '3 instruments' not in labels
    assert labels[-1] == 'the box'
    assert 'QL8' in fig._suptitle.get_text()


def test_zoom_ladder_figure_is_rows_by_levels():
    rows = {'AMSR2': (elements('AMSR2_S5', 0), 'Tc1'), 'GMI': (elements('GMI_S1', 4, seed=1), 'Tc1')}
    fig = zp.plot_zoom_ladder(rows, [4, 8, 10], REGION, 'the box', POINT, 'the point',
                              value_label='Brightness temperature (K)', highlight='AMSR2')
    axes = map_axes(fig)
    assert len(axes) == 6
    assert [ax.get_title() for ax in axes[:3]] == [zp.level_label(n) for n in (4, 8, 10)]
    assert 'AMSR2' in [t.get_text() for t in axes[0].texts]
    assert 'GMI' in [t.get_text() for t in axes[3].texts]
    widths = [ax.spines['geo'].get_linewidth() for ax in axes]
    assert min(widths[:3]) > max(widths[3:])            # only the highlighted row is framed
    stats = zoom.trixel_stats(rows['GMI'][0], 10, 'Tc1')
    corner = axes[5].texts[0].get_text()
    assert corner.startswith(f"{len(stats):,} trixels")
    assert f"average {400 / len(stats):.1f} data elements" in corner
    with pytest.raises(KeyError):
        zp.plot_zoom_ladder(rows, [4], REGION, highlight='SSMIS')
    colorbars = [ax for ax in fig.axes if ax not in axes]
    assert colorbars and colorbars[0].get_ylabel() == 'Brightness temperature (K)'


def test_matchup_figure_has_a_scatter_per_level_and_a_difference_map():
    a, g = elements('AMSR2_S5', 0, n=800), elements('GMI_S1', 4, n=800, seed=1, value=254.0)
    matched = {level: zoom.matchup(a, g, level, 'Tc1') for level in (6, 8)}
    fig = zp.plot_matchup(matched, ('AMSR2', 'GMI'), 8, REGION, 'the box')
    maps = map_axes(fig)
    scatters = [ax for ax in fig.axes if ax not in maps and ax.get_xlabel().startswith('GMI')]
    assert len(maps) == 1 and len(scatters) == 2
    assert 'Difference at QL8' in maps[0].get_title()
    assert f"{len(matched[8]):,} matched trixels" in scatters[1].get_title()
    assert scatters[0].get_ylabel() == 'AMSR2 (K)'


def test_matchup_figure_needs_the_map_level_among_the_matches():
    a = elements('AMSR2_S5', 0)
    with pytest.raises(KeyError):
        zp.plot_matchup({6: zoom.matchup(a, a, 6, 'Tc1')}, ('A', 'B'), 9, REGION)


def test_element_closeup_reports_each_instruments_index_levels():
    fine = elements('AMSR2_S5', 0, level=11)
    coarse = pd.concat([elements('ATMS_S3', 9, level=8, n=40, seed=2),
                        elements('ATMS_S3', 9, level=9, n=40, seed=3)], ignore_index=True)
    place = shapely.geometry.box(-78.2, 37.6, -77.8, 37.9)
    cover = zoom.cover_trixels(zoom.region_cover(place, 9), 9)
    fig = zp.plot_element_closeup(
        {'AMSR2 89 GHz': (fine, 'Tc1'), 'ATMS 88.2 GHz': (coarse, 'Tc1'),
         'nothing here': (fine.iloc[:0], 'Tc1')},
        (-78.8, -77.2, 37.2, 38.3), place, 'the place', cover=cover, cover_label='its cover')
    axes = map_axes(fig)
    assert 'indexed at QL11' in axes[0].get_title()
    assert 'indexed at QL8–QL9' in axes[1].get_title()
    assert 'no data elements in view' in axes[2].get_title()
    labels = [t.get_text() for t in fig.legends[0].get_texts()]
    assert labels == ['the place', 'its cover']
    assert fig.legends[0].legend_handles[0].get_color() == zp.PLACE_COLOR


def test_the_marked_place_is_yellow_with_a_black_edge():
    handle = zp._region_handles('the box', POINT, 'the point')[-1]
    assert handle.get_markerfacecolor() == zp.PLACE_COLOR
    assert handle.get_markeredgecolor() == 'black'
