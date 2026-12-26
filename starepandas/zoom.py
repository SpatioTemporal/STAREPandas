"""Fine-resolution analysis of data elements stored in coarse pods.

STARE-PODS partitions at ``MAX_PARTITION_LEVEL`` (QL4), but every data
element inside a chunk keeps its own full-precision STARE index: the location
bits are exact and the level field records the element's sampling distance.
The trixel that holds an element at *any* level is therefore one integer
operation away — no finer chunks, no second index, no regridding.

Everything here is a pure function over arrays of STARE indices or frames
that carry a ``sids`` column (what ``read_chunks`` returns); nothing touches
the catalog or the object store. The module name says what the functions do:
the store answers at QL4, the analysis *zooms* to the level it needs.

Vocabulary: a **pod** is a storage trixel (QL4); a **trixel** here is an
analysis unit at whatever level the caller asks for.
"""

import numpy
import pandas
import pystare

from starepandas.staredataframe import sid_to_podcode

__all__ = [
    'trixel_at_level', 'index_level', 'region_cover', 'cover_trixels',
    'in_cover', 'own_trixel', 'trixel_stats', 'matchup', 'matchup_summary',
    'zoom_ladder', 'element_catalog', 'trixel_conjunctions', 'MAX_LEVEL',
]

MAX_LEVEL = 27          # finest STARE quadfurcation level
_LEVEL_BITS = 5         # the low bits of an index hold its level


def _validate_level(level):
    if isinstance(level, bool) or not isinstance(level, (int, numpy.integer)):
        raise TypeError(f"level must be an integer, got {type(level).__name__}")
    if not 0 <= level <= MAX_LEVEL:
        raise ValueError(f"level must be between 0 and {MAX_LEVEL}, got {level}")
    return int(level)


def _as_sids(sids):
    return numpy.ascontiguousarray(numpy.asarray(sids, dtype=numpy.int64))


def index_level(sids):
    """The level recorded in each STARE index.

    For a data element this is the level the ingest chose from the spacing
    of its neighbours — the element's sampling distance, not its footprint.

    Parameters
    ----------
    sids : array-like of int
        STARE indices.

    Returns
    -------
    numpy.ndarray
        One level per index.
    """
    return numpy.asarray(pystare.spatial_resolution(_as_sids(sids)))


def trixel_at_level(sids, level):
    """The trixel that holds each index at ``level``.

    The index of the level-``level`` trixel containing each input location:
    the location bits below ``level`` are cleared and the level field is set.
    With ``level`` = the partition level this is the element's pod
    (``sid_to_podcode`` of the result is the pod code).

    Parameters
    ----------
    sids : array-like of int
        STARE indices; data-element indices carry a full-precision location,
        so any ``level`` up to 27 is meaningful as a *location*. Whether it is
        meaningful as a *measurement* depends on the instrument — see
        :func:`index_level`.
    level : int
        Target level, 0–27.

    Returns
    -------
    numpy.ndarray of int64
        One trixel index per input.
    """
    level = _validate_level(level)
    sids = _as_sids(sids)
    if sids.size == 0:
        return sids.copy()
    return numpy.asarray(pystare.spatial_clear_to_resolution(
        pystare.spatial_coerce_resolution(sids, level)), dtype=numpy.int64)


def own_trixel(sids):
    """Each index's trixel at the index's own level.

    For a data element this is the trixel whose size matches the element's
    sampling distance — a coarse-sampling instrument gets large trixels, a
    fine one small trixels. It contains the element's centre; it is not
    centred on it.

    Parameters
    ----------
    sids : array-like of int
        STARE indices.

    Returns
    -------
    numpy.ndarray of int64
        One trixel index per input, at the input's own level.
    """
    sids = _as_sids(sids)
    if sids.size == 0:
        return sids.copy()
    return numpy.asarray(pystare.spatial_clear_to_resolution(sids), dtype=numpy.int64)


def region_cover(geometry, level):
    """STARE cover of a shapely geometry, down to ``level``.

    Trixels wholly inside the region stay coarse, so from a few levels down
    the cover mixes levels; :func:`cover_trixels` turns it into trixels of one
    level. Accepts a Polygon or a MultiPolygon.

    Parameters
    ----------
    geometry : shapely Polygon or MultiPolygon
        The region, in lon/lat degrees.
    level : int
        Finest level the cover may use.

    Returns
    -------
    numpy.ndarray of int64
        Sorted, de-duplicated cover indices.
    """
    from starepandas.tools.spatial_conversions import sids_from_shapely
    level = _validate_level(level)
    if geometry.geom_type not in ('Polygon', 'MultiPolygon'):
        raise TypeError("region_cover needs a Polygon or MultiPolygon, "
                        f"got {geometry.geom_type}")
    return numpy.unique(_as_sids(sids_from_shapely(geometry, level, force_ccw=True)))


def cover_trixels(cover, level):
    """The level-``level`` trixels a cover touches.

    A cover trixel finer than ``level`` contributes its ancestor; a coarser
    one contributes all of its descendants at ``level``. The result is the
    set of analysis trixels that belong to the region at that level.

    Parameters
    ----------
    cover : array-like of int
        Cover indices (any mix of levels), e.g. from :func:`region_cover`.
    level : int
        The analysis level.

    Returns
    -------
    numpy.ndarray of int64
        Sorted, de-duplicated trixel indices, all at ``level``.
    """
    level = _validate_level(level)
    cover = _as_sids(cover)
    if cover.size == 0:
        return cover.copy()
    own = index_level(cover)
    parts = [trixel_at_level(cover[own >= level], level)]
    step = numpy.int64(1) << numpy.int64(_LEVEL_BITS + 2 * (MAX_LEVEL - level))
    for coarse in numpy.unique(own[own < level]):
        base = trixel_at_level(cover[own == coarse], level)   # first descendant
        children = numpy.arange(4 ** int(level - coarse), dtype=numpy.int64) * step
        parts.append((base[:, None] + children[None, :]).ravel())
    return numpy.unique(numpy.concatenate(parts))


def in_cover(sids, cover):
    """Which indices fall inside a cover.

    The cover is slightly generous at a region's boundary (it is made of
    whole trixels), and never misses a location inside the region.

    Parameters
    ----------
    sids : array-like of int
        Data-element indices.
    cover : array-like of int
        Cover indices, e.g. from :func:`region_cover`.

    Returns
    -------
    numpy.ndarray of bool
        One flag per index.
    """
    sids, cover = _as_sids(sids), _as_sids(cover)
    if sids.size == 0 or cover.size == 0:
        return numpy.zeros(sids.shape, dtype=bool)
    return numpy.asarray(pystare.intersects(cover, sids), dtype=bool)


def _require_columns(frame, columns):
    missing = [c for c in columns if c not in frame.columns]
    if missing:
        raise KeyError(f"frame is missing column(s) {missing}")


def trixel_stats(frame, level, value=None, sids='sids', time='timestamp'):
    """Per-trixel summary of data elements at ``level``.

    An element belongs to the trixel that holds its centre; nothing is spread
    over a footprint.

    Parameters
    ----------
    frame : pandas.DataFrame
        Data elements with a STARE index column.
    level : int
        The analysis level.
    value : str, optional
        Column to average. Elements whose value is missing are left out.
    sids, time : str
        Column names of the index and (optional) observation time.

    Returns
    -------
    pandas.DataFrame
        Indexed by trixel (``trixel``), with ``n`` (elements), and — when the
        inputs have them — ``mean`` and ``sd`` of ``value`` and ``time`` (the
        elements' mean observation time).
    """
    _require_columns(frame, [sids] + ([value] if value else []))
    data = {'trixel': trixel_at_level(frame[sids].to_numpy(), level)}
    if value:
        data['value'] = frame[value].to_numpy(dtype=float)
    if time in frame.columns:
        data['time'] = frame[time].to_numpy()
    table = pandas.DataFrame(data)
    if value:
        table = table[numpy.isfinite(table['value'])]
    grouped = table.groupby('trixel', sort=True)
    out = grouped.size().rename('n').to_frame()
    if value:
        out['mean'] = grouped['value'].mean()
        out['sd'] = grouped['value'].std(ddof=0)
    if 'time' in table.columns:
        out['time'] = grouped['time'].mean()
    return out


def matchup(a, b, level, value_a, value_b=None, sids='sids', time='timestamp'):
    """Match two sets of data elements trixel by trixel.

    Parameters
    ----------
    a, b : pandas.DataFrame
        Data elements of two swaths.
    level : int
        The analysis level; a trixel is matched when both swaths have at
        least one element in it.
    value_a, value_b : str
        Columns to compare (``value_b`` defaults to ``value_a``).
    sids, time : str
        Column names of the index and observation time.

    Returns
    -------
    pandas.DataFrame
        Indexed by trixel: ``a``/``b`` (trixel means), ``n_a``/``n_b``,
        ``difference`` (a − b) and, when both frames carry times,
        ``minutes_apart`` (b − a).
    """
    stats_a = trixel_stats(a, level, value_a, sids=sids, time=time)
    stats_b = trixel_stats(b, level, value_b or value_a, sids=sids, time=time)
    both = stats_a.join(stats_b, lsuffix='_a', rsuffix='_b', how='inner')
    out = pandas.DataFrame({
        'a': both['mean_a'], 'b': both['mean_b'],
        'n_a': both['n_a'], 'n_b': both['n_b'],
        'difference': both['mean_a'] - both['mean_b'],
    })
    if 'time_a' in both.columns and 'time_b' in both.columns:
        out['minutes_apart'] = (both['time_b'] - both['time_a']).dt.total_seconds() / 60
    return out


def matchup_summary(matched, time_apart='median'):
    """One-line statistics of a :func:`matchup` result.

    Parameters
    ----------
    matched : pandas.DataFrame
    time_apart : {'median', 'average'}
        How the absolute time differences are summarized.

    Returns
    -------
    dict
        ``trixels``, ``correlation`` (NaN below five matches or without
        variance), ``mean_difference``, ``sd_difference`` and — when present —
        ``median_minutes_apart`` or ``average_minutes_apart``, as asked.
    """
    if time_apart not in ('median', 'average'):
        raise ValueError(f"time_apart must be 'median' or 'average', not {time_apart!r}")
    n = len(matched)
    varied = n >= 5 and matched['a'].std() > 0 and matched['b'].std() > 0
    summary = {
        'trixels': n,
        'correlation': float(numpy.corrcoef(matched['a'], matched['b'])[0, 1]) if varied else numpy.nan,
        'mean_difference': float(matched['difference'].mean()) if n else numpy.nan,
        'sd_difference': float(matched['difference'].std(ddof=0)) if n else numpy.nan,
    }
    if 'minutes_apart' in matched.columns:
        apart = matched['minutes_apart'].abs()
        summary[f'{time_apart}_minutes_apart'] = (
            float(apart.median() if time_apart == 'median' else apart.mean()) if n else numpy.nan)
    return summary


def zoom_ladder(frames, levels, sids='sids'):
    """How a set of swaths populates the trixels of each level.

    Parameters
    ----------
    frames : dict
        ``{label: DataFrame}`` of data elements, one entry per swath.
    levels : iterable of int
        Levels to tabulate.
    sids : str
        Index column name.

    Returns
    -------
    pandas.DataFrame
        One row per level: ``level``, ``scale_km`` (rough trixel edge), then
        per label ``<label> trixels`` and ``<label> per trixel`` (median
        elements in an occupied trixel), and ``shared`` — the trixels every
        swath has an element in.
    """
    rows = []
    for level in levels:
        level = _validate_level(level)
        row = {'level': level, 'scale_km': float(pystare.spatial_scale_km(level))}
        shared = None
        for label, frame in frames.items():
            trixels, counts = numpy.unique(
                trixel_at_level(frame[sids].to_numpy(), level), return_counts=True)
            row[f'{label} trixels'] = len(trixels)
            row[f'{label} per trixel'] = float(numpy.median(counts)) if len(counts) else numpy.nan
            shared = trixels if shared is None else numpy.intersect1d(shared, trixels)
        row['shared'] = 0 if shared is None else len(shared)
        rows.append(row)
    return pandas.DataFrame(rows)


def element_catalog(frame, level, swath=('Dataset', 'granule'), sids='sids',
                    time='timestamp'):
    """A temporal catalog of data elements at ``level``.

    The catalog of the store has one record per chunk: pod code, scan group
    and the time range of the elements in it. This builds the same four
    columns from downloaded data elements, one record per swath per
    level-``level`` trixel — so :func:`starepandas.overlap.rendezvous_events`
    finds conjunctions at the fine level exactly as it does at the pod level.

    Parameters
    ----------
    frame : pandas.DataFrame
        Data elements with index, time and the ``swath`` columns.
    level : int
        The analysis level.
    swath : sequence of str
        Columns that identify one orbit swath; the first must be the scan
        group (``Dataset``), which the conjunction search folds to its
        instrument.
    sids, time : str
        Column names of the index and observation time.

    Returns
    -------
    pandas.DataFrame
        ``podcode`` (the trixel's code at ``level``), ``Dataset``,
        ``t_start``, ``t_end`` plus the remaining swath columns and ``trixel``
        (the trixel's index).
    """
    swath = list(swath)
    _require_columns(frame, [sids, time] + swath)
    if swath[0] != 'Dataset':
        raise ValueError("the first swath column must be 'Dataset'")
    table = frame[swath].copy()
    table['trixel'] = trixel_at_level(frame[sids].to_numpy(), level)
    table['time'] = frame[time].to_numpy()
    out = (table.groupby(['trixel'] + swath, sort=True, observed=True)['time']
           .agg(t_start='min', t_end='max').reset_index())
    codes = {int(t): sid_to_podcode(int(t)) for t in out['trixel'].unique()}
    out.insert(0, 'podcode', out['trixel'].map(codes))
    return out


def trixel_conjunctions(frame, level, dt, swath=('Dataset', 'granule'),
                        sids='sids', time='timestamp'):
    """How many instruments observed each level-``level`` trixel together.

    Runs the store's conjunction search on the data elements themselves: a
    trixel's count is the largest number of instruments that observed it
    within ``dt`` of one another, by the same rule the pod-level search uses
    (an instrument joins while an earlier one's observation is at most ``dt``
    old). A trixel only one instrument reached counts 1.

    Parameters
    ----------
    frame : pandas.DataFrame
        Data elements with index, time and the ``swath`` columns.
    level : int
        The analysis level.
    dt : pandas.Timedelta
        The conjunction window.
    swath, sids, time
        As for :func:`element_catalog`.

    Returns
    -------
    pandas.Series
        Indexed by trixel index (``trixel``), integer instrument counts,
        named ``instruments``; one entry per trixel that holds any element.
    """
    from starepandas.overlap import rendezvous_events
    catalog = element_catalog(frame, level, swath=swath, sids=sids, time=time)
    counts = pandas.Series(1, index=pandas.Index(
        numpy.unique(catalog['trixel'].to_numpy()), name='trixel'), name='instruments')
    if catalog.empty:
        return counts.astype(int)
    events = rendezvous_events(catalog, dt)
    if len(events):
        code_to_trixel = dict(zip(catalog['podcode'], catalog['trixel']))
        widest = (events.assign(n=events['instruments'].map(len),
                                trixel=events['podcode'].map(code_to_trixel))
                  .groupby('trixel')['n'].max())
        counts.loc[widest.index] = widest.to_numpy()
    return counts.astype(int)
