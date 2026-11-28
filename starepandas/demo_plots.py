"""Plot helpers for the STARE-PODS example demos.

The overlap analytics (:mod:`starepandas.overlap`) answer *which* pods hold a
rendezvous and *when*, but a matrix of counts hides the geometry that produces
it. These two figures show it:

* :func:`plot_pod_coverage` — the level-4 pods each instrument's chunks
  occupy, on a world map. Makes the orbital geometry obvious: GMI's 65°
  inclination confines it to a ±67° band, while the sun-synchronous
  instruments run pole to pole, so the two only meet at certain latitudes.
* :func:`plot_rendezvous` — one pod, zoomed: the swaths that meet there
  (space) beside their pass windows (time). A rendezvous needs *both*, and a
  single map cannot show the temporal half.

Everything here takes already-loaded frames — the same
``podcode``/``Dataset``/``t_start``/``t_end`` catalog and the ordinary chunk
frames — so it works identically against the local SQLite/Parquet store and
against S3 + RDS. Each function returns a Matplotlib ``Figure``; callers
decide whether to ``savefig`` (scripts) or let the notebook display it.
"""

import cartopy.crs as ccrs
import cartopy.feature as cfeature
import geopandas
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import pandas as pd

import starepandas
from starepandas.overlap import fold_instrument
from starepandas.staredataframe import (
    MAX_PARTITION_LEVEL, parse_chunk_filename, podcode_to_sid, sid_to_podcode,
)

#: How the demos name the pod level in figure text — "QL4" (STARE
#: quadfurcation level 4), the same word the notebooks use, never "level-4".
POD_LEVEL_LABEL = f"QL{MAX_PARTITION_LEVEL}"

#: Stable per-instrument colors, so the two figures (and the two demos) agree.
INSTRUMENT_COLORS = {
    'GMI': '#e6194b',
    'SSMIS': '#3cb44b',
    'AMSR2': '#4363d8',
    'ATMS': '#f58231',
}

_DEFAULT_COLOR = '#808080'


def _color(instrument):
    """Colour for an instrument *or* one of its scan groups: ``'GMI_S1'``
    draws in GMI's colour, so a figure keyed by scan group (``fold=False``
    loaders) stays consistent with the instrument-keyed ones. A label that
    carries a satellite after the scan group — ``'ATMS_S1 (NOAA-21)'``, as
    :func:`swath_pixels` builds — keys on its first word, so the three ATMS
    platforms share ATMS's colour."""
    head = instrument.split()[0] if instrument.strip() else instrument
    return INSTRUMENT_COLORS.get(fold_instrument(head), _DEFAULT_COLOR)


#: Satellite names for the platform field of a granule name (its second
#: dot-field: ``1C.NOAA21.ATMS…`` → ``NOAA21``), used to label swaths.
SATELLITES = {
    'GPM': 'GPM', 'F18': 'DMSP F18', 'GCOMW1': 'GCOM-W1',
    'NPP': 'Suomi NPP', 'NOAA20': 'NOAA-20', 'NOAA21': 'NOAA-21',
}


def swath_label(dataset, granule):
    """``'ATMS_S1 (NOAA-21)'`` — the scan group plus the satellite that flew
    the granule, so two swaths of the same instrument on different platforms
    stay apart in a legend."""
    platform = granule.split('.')[1] if granule.count('.') >= 2 else granule
    return f"{dataset} ({SATELLITES.get(platform, platform)})"


def pod_trixels(podcodes):
    """Trixel polygons for pod codes, ready to hand to cartopy.

    Built with ``wrap_lon=False`` and then split at the antimeridian. The
    default ``wrap_lon=True`` normalises every longitude into [-180, 180],
    which silently ruins any trixel straddling the antimeridian: a triangle
    with corners at 178° and -179° becomes a polygon spanning ~357° the wrong
    way round, and fills a band clean across the map at that latitude. Keeping
    longitudes continuous and splitting into a MultiPolygon draws both halves
    where they belong.

    Parameters
    ----------
    podcodes : iterable of str
        Pod codes (e.g. ``"q003200"``).

    Returns
    -------
    geopandas.GeoSeries
        One (multi)polygon per pod code, in lon/lat degrees.
    """
    return sid_trixels([podcode_to_sid(podcode) for podcode in podcodes])


def sid_trixels(sids):
    """Trixel polygons for STARE indices of any level, ready for cartopy.

    The general form of :func:`pod_trixels` (which see for why the trixels
    are built unwrapped and then split at the antimeridian): each index is
    drawn as the trixel of its own level.

    Parameters
    ----------
    sids : iterable of int
        STARE indices.

    Returns
    -------
    geopandas.GeoSeries
        One (multi)polygon per index, in lon/lat degrees, in input order.
    """
    frame = starepandas.STAREDataFrame({'sids': [int(s) for s in sids]})
    frame.set_sids('sids', inplace=True)
    frame.set_trixels(frame.make_trixels(wrap_lon=False), inplace=True)
    split = frame.split_antimeridian()
    return geopandas.GeoSeries(split[split._trixel_column_name])


def _pod_widths(events):
    """Per pod, how many instruments its *widest* rendezvous involves."""
    return events.groupby('podcode')['instruments'].apply(lambda s: s.map(len).max())


def widest_rendezvous(events):
    """The pod holding the widest rendezvous, and the instant it completes.

    Parameters
    ----------
    events : pandas.DataFrame
        Events frame from :func:`starepandas.overlap.rendezvous_events`.

    Returns
    -------
    tuple
        ``(podcode, meeting_time, n_instruments)``. ``meeting_time`` is the
        arrival of the *last* of the co-active passes — the moment the
        rendezvous is complete.

    Raises
    ------
    ValueError
        If ``events`` is empty.
    """
    if events.empty:
        raise ValueError("no rendezvous events to plot")
    widest = events['instruments'].map(len).max()
    return rendezvous_of_size(events, int(widest))


def _pod_footprints(metadata, meetings=None, window=None):
    """Pixels per (pod, instrument), from the catalog's per-chunk ``num_rows``.

    With ``meetings`` (pod → rendezvous instant) and ``window``, each chunk
    counts only for the share of its span lying inside
    ``[meeting − window, meeting + window]``. That is the difference between
    "how much of this pod did the instrument ever see" and "how much did it
    see *at the rendezvous*" — an instrument can own hundreds of pixels in a
    pod and still contribute a 21-pixel sliver to the meeting being drawn.

    Prorating rather than counting an overlapping chunk in full matters
    because ``[t_start, t_end]`` is an *envelope*: a granule that crosses one
    pod twice stores both passes in a single chunk spanning the hour and a
    half between them. Such a chunk is down-weighted, which is right — only
    part of it is ever present at one meeting. Pixels are near-uniform in
    time within a pass, so the estimate is good enough to rank examples by;
    it is never used to decide whether a rendezvous happened.
    """
    frame = metadata[['podcode', 'Dataset', 'num_rows']].copy()
    frame['instrument'] = metadata['Dataset'].map(fold_instrument)

    if meetings is not None and window is not None \
            and {'t_start', 't_end'} <= set(metadata.columns):
        # Drop chunks of pods with no meeting before clipping: a NaT in the
        # clip bound is filled with ``inf``, which turns the comparison into
        # an object-dtype one and raises.
        centre = pd.to_datetime(frame['podcode'].map(meetings), errors='coerce')
        frame = frame[centre.notna()]
        centre = centre[centre.notna()]
        t_start = pd.to_datetime(metadata['t_start'], errors='coerce')[frame.index]
        t_end = pd.to_datetime(metadata['t_end'], errors='coerce')[frame.index]
        inside = (t_end.clip(upper=centre + window)
                  - t_start.clip(lower=centre - window)).dt.total_seconds()
        span = (t_end - t_start).dt.total_seconds()
        # An instantaneous chunk has no span to take a share of: it is either
        # in the window or out of it.
        share = (inside.clip(lower=0) / span).where(span > 0, (inside >= 0) * 1.0)
        frame['num_rows'] = (frame['num_rows'] * share.fillna(0)).round()

    return frame.groupby(['podcode', 'instrument'])['num_rows'].sum()


#: A participant contributing fewer pixels than this only clipped a corner of
#: the pod. True, but illegible: a swath genuinely crossing a level-4 pod
#: (~500 km) leaves thousands of pixels behind, so a few hundred means a
#: sliver. Used to rank examples, never to reject a rendezvous outright.
LEGIBLE_PIXELS = 250


def _exact_width_candidates(events, n_instruments, metadata, min_pixels, window):
    """Pods whose widest rendezvous is exactly ``n``, best example first.

    Returns ``[(podcode, combination, meeting, legible)]`` sorted by how well
    the pod illustrates an ``n``-way — its *least* represented participant's
    pixel count, since a pod is only as legible as its thinnest swath — with
    pod code breaking ties so a re-run tells the same story.
    """
    if events.empty:
        return []
    widths = _pod_widths(events)
    candidates = list(widths.index[widths == n_instruments])
    if not candidates:
        return []

    scoped = events[events['podcode'].isin(candidates)
                    & (events['instruments'].map(len) == n_instruments)].copy()
    scoped['combination'] = scoped['instruments'].map(tuple)
    combos = scoped.groupby('podcode')['combination'].first()

    # Time each pod by the *same* combination it is scored on. A pod can hold
    # several distinct pairs at different hours; timing it by one and judging
    # it by another would centre the picture on a window the swaths never
    # share.
    on_combination = scoped[scoped['combination'] == scoped['podcode'].map(combos)]
    meetings = on_combination.groupby('podcode')['time'].min()

    if metadata is None:
        # Nothing to measure a footprint with: fall back to the busiest pod,
        # and call every candidate legible since the sliver test needs pixels.
        counts = events[events['podcode'].isin(candidates)].groupby('podcode').size()
        rank = {p: int(counts[p]) for p in meetings.index}
        legible = dict.fromkeys(rank, True)
    else:
        footprints = _pod_footprints(metadata, meetings, window)
        rank = {p: min(int(footprints.get((p, instrument), 0))
                       for instrument in combos[p])
                for p in meetings.index}
        legible = {p: pixels >= min_pixels for p, pixels in rank.items()}

    ranked = sorted(rank, key=lambda p: (-rank[p], p))
    return [(p, combos[p], meetings[p], legible[p]) for p in ranked]


def rendezvous_examples(events, n_instruments, count=1, metadata=None,
                        window=None, min_pixels=LEGIBLE_PIXELS):
    """Representative pods whose widest rendezvous is *exactly* ``n``.

    "Exactly" matters: every pod holding a 4-way also holds 2- and 3-way
    combinations, so a pod that merely *contains* an n-way one would
    illustrate a "2-way" with a picture of four instruments. Only pods whose
    maximum is ``n`` are considered.

    With ``count`` above 1 the examples are spread across *different*
    instrument combinations wherever the data allows — three GMI+SSMIS pods
    tell one story three times, whereas GMI+SSMIS, AMSR2+ATMS and ATMS+SSMIS
    show that a rendezvous is not a property of one pair of satellites. Pods
    whose thinnest participant is a sliver (< ``min_pixels``) are held back
    and used only if there are not otherwise enough examples — so a width
    with just two legible-or-not pods still yields two.

    Selection is deterministic (ties broken by pod code) so a re-run tells the
    same story.

    Parameters
    ----------
    events : pandas.DataFrame
        Events frame from :func:`starepandas.overlap.rendezvous_events`.
    n_instruments : int
        Rendezvous width to look for (2 = a pair, 3 = a trio, ...).
    count : int, optional
        How many examples to return. Fewer are returned when the catalog
        holds fewer — no error, so a demo degrades rather than breaks.
    metadata : pandas.DataFrame, optional
        Full metadata rows (needs ``podcode``, ``Dataset``, ``num_rows``).
        Falls back to ranking by event count when omitted.
    window : pandas.Timedelta, optional
        Half-width of the window the caller will draw, i.e. the sweep's Δt.
        Given it (and ``t_start``/``t_end`` on ``metadata``), footprints count
        only the chunks present *at the rendezvous* rather than every chunk
        the instrument ever wrote to that pod — the difference between a real
        swath and a sliver that merely clips the pod on some other orbit.
    min_pixels : int, optional
        Sliver threshold; see :data:`LEGIBLE_PIXELS`.

    Returns
    -------
    list of tuple
        ``[(podcode, meeting_time, n_instruments)]``, best example first.
        ``meeting_time`` is the completion of an ``n``-instrument rendezvous
        in that pod.

    Raises
    ------
    ValueError
        If no pod's widest rendezvous is exactly ``n_instruments``.
    """
    ranked = _exact_width_candidates(events, n_instruments, metadata,
                                     min_pixels, window)
    if not ranked:
        raise ValueError(
            f"no pod has a rendezvous of exactly {n_instruments} instruments"
        )

    # Round-robin over combinations: best pod of the best combination, then
    # the best of the next, and only then a second pod from a combination
    # already shown.
    by_combination = {}
    for podcode, combination, _meeting, legible in ranked:
        if legible:
            by_combination.setdefault(combination, []).append(podcode)

    selected = []
    while len(selected) < count and any(by_combination.values()):
        for pods in by_combination.values():
            if pods:
                selected.append(pods.pop(0))
                if len(selected) == count:
                    break

    # Short on legible pods — top up with the slivers rather than returning
    # fewer examples than the catalog can actually show.
    for podcode, _combination, _meeting, legible in ranked:
        if len(selected) == count:
            break
        if not legible:
            selected.append(podcode)

    meetings = {podcode: meeting for podcode, _combination, meeting, _ in ranked}
    return [(podcode, meetings[podcode], int(n_instruments))
            for podcode in selected]


def rendezvous_of_size(events, n_instruments, metadata=None, window=None):
    """The single best pod whose widest rendezvous is *exactly* ``n``.

    Thin wrapper over :func:`rendezvous_examples`; see it for the selection
    rules.

    Returns
    -------
    tuple
        ``(podcode, meeting_time, n_instruments)``.

    Raises
    ------
    ValueError
        If no pod's widest rendezvous is exactly ``n_instruments``.
    """
    return rendezvous_examples(events, n_instruments, metadata=metadata,
                               window=window)[0]


def plot_pod_coverage(catalog, highlight=(), instruments=None, figsize=(14, 7),
                      group_by=None, extent=None, region=None):
    """World map, one panel per instrument, of the pods its chunks occupy.

    Parameters
    ----------
    catalog : pandas.DataFrame
        Temporal catalog (``podcode`` + ``Dataset`` columns). Scan groups are
        folded, so ``GMI_S1``/``GMI_S2`` share the ``GMI`` panel.
    group_by : str, optional
        A column of ``catalog`` to panel by instead of the instrument —
        e.g. a per-swath label, so six orbit swaths get six panels (three
        ATMS satellites apart) rather than four. Panels follow the column's
        order of first appearance; each is coloured by its instrument.
    region : shapely geometry, optional
        A region of interest drawn as a dashed outline on every panel.
    extent : tuple, optional
        ``(lon_min, lon_max, lat_min, lat_max)`` to zoom every panel to,
        with state and country borders drawn; default is the whole globe.
    highlight : optional
        Pods to outline in every panel. Either an iterable of pod codes
        (outlined in black — typically the pods holding the widest
        rendezvous), or an iterable of ``(podcodes, color, label)`` groups
        drawn in order, e.g. ``[(quad_pods, 'black', '4-way'),
        (trio_pods, 'gold', '3-way')]``. Empty groups are skipped.
    instruments : list of str, optional
        Panel order. Defaults to every instrument in ``catalog``, sorted.
    figsize : tuple, optional
        Figure size in inches.

    Returns
    -------
    matplotlib.figure.Figure
    """
    folded = catalog.assign(instrument=catalog['Dataset'].map(fold_instrument))
    panel_col = group_by or 'instrument'
    if instruments is None:
        instruments = (list(pd.unique(folded[panel_col])) if group_by
                       else sorted(folded['instrument'].unique()))

    highlight = list(highlight)
    if highlight and isinstance(highlight[0], str):
        highlight = [(highlight, 'black', None)]
    groups = [(list(pods), color, label)
              for pods, color, label in highlight if len(list(pods))]
    group_geoms = [(pod_trixels(pods), color) for pods, color, _ in groups]

    columns = 2 if len(instruments) > 1 else 1
    rows = -(-len(instruments) // columns)
    fig, axes = plt.subplots(rows, columns, figsize=figsize,
                             subplot_kw={'projection': ccrs.PlateCarree()},
                             squeeze=False)
    for ax, instrument in zip(axes.ravel(), instruments):
        panel = folded[folded[panel_col] == instrument]
        pods = sorted(panel['podcode'].unique())
        color = _color(instrument if not group_by else str(panel['instrument'].iloc[0]))
        ax.add_geometries(pod_trixels(pods), crs=ccrs.PlateCarree(),
                          facecolor=color, edgecolor='none', alpha=0.45)
        for geoms, color in group_geoms:
            ax.add_geometries(geoms, crs=ccrs.PlateCarree(),
                              facecolor='none', edgecolor=color, linewidth=1.6)
        if region is not None:
            ax.add_geometries([region], crs=ccrs.PlateCarree(), facecolor='none',
                              edgecolor='black', linestyle='--', linewidth=1.2, zorder=6)
        ax.add_feature(cfeature.COASTLINE, linewidth=0.4)
        if extent is None:
            ax.set_global()
        else:
            ax.add_feature(cfeature.STATES.with_scale('50m'), linewidth=0.3,
                           edgecolor='#9a9a9a')
            ax.add_feature(cfeature.BORDERS.with_scale('50m'), linewidth=0.4)
            ax.set_extent(list(extent), crs=ccrs.PlateCarree())
        ax.set_title(f"{instrument} — {len(pods)} {POD_LEVEL_LABEL} pods", fontsize=10)

    for ax in axes.ravel()[len(instruments):]:
        ax.set_visible(False)

    legend = " · ".join(
        f"{color} = {label + ': ' if label else ''}{', '.join(pods)}"
        for pods, color, label in groups)
    subtitle = (("Pods each orbit swath's chunks occupy" if group_by
                 else "Pods each instrument's chunks occupy")
                + (f"\n{legend}" if legend else ""))
    fig.suptitle(subtitle, fontsize=11)
    fig.tight_layout()
    return fig


def chunk_pixels(demo, rows, window, fold=True):
    """Download the given metadata rows' chunks and return their pixels.

    The shared loader behind :func:`pod_pixels` (one pod) and
    :func:`plot_region_result` (an arbitrary query result). Pixels outside
    ``window`` are dropped; keys are instruments (``fold=True``) or the
    per-swath dataset names.
    """
    if rows.empty:
        return {}
    frames = {}
    for dataset, chunk in demo.download_and_analyze(rows).items():
        selected = chunk[chunk['timestamp'].between(*window)]
        if not selected.empty:
            key = fold_instrument(dataset) if fold else dataset
            frames.setdefault(key, []).append(
                selected[['lat', 'lon', 'timestamp']])
    return {key: pd.concat(parts) for key, parts in frames.items()}


def swath_pixels(demo, rows, window, label=swath_label):
    """Download chunks and return their pixels keyed **per orbit swath**.

    :func:`chunk_pixels` keys by scan group, which merges every granule of
    that scan group into one frame — three ATMS platforms crossing a pod an
    hour apart become one ``ATMS_S1`` entry. This loader keeps one entry per
    ``(scan group, granule)``, labelled by ``label(dataset, granule)`` —
    by default :func:`swath_label`, ``'ATMS_S1 (NOAA-21)'``.

    Parameters
    ----------
    demo : StarePodsDemo or LocalStarePodsDemo
        Used only for its ``download_and_analyze``.
    rows : pandas.DataFrame
        Metadata rows (``group_path`` + ``Dataset``) of the chunks to open.
    window : tuple of pandas.Timestamp
        ``(start, end)``; pixels outside it are dropped.
    label : callable, optional
        ``label(dataset, granule_basename) -> str`` naming each swath.

    Returns
    -------
    dict
        ``{label: DataFrame}`` with ``lat``/``lon``/``timestamp``, in order
        of first pixel time. When one satellite contributes two granules
        (successive orbits over the same pod) the second label carries the
        orbit number — ``'ATMS_S1 (NOAA-21) #011648'`` — so no swath is
        silently merged into another.
    """
    if rows.empty:
        return {}
    granules = [parse_chunk_filename(path)[1] for path in rows['group_path']]
    frames = {}
    for granule in dict.fromkeys(granules):            # first-seen order, no dups
        sub = rows[[g == granule for g in granules]]
        for dataset, pixels in chunk_pixels(demo, sub, window, fold=False).items():
            key = label(dataset, granule)
            if key in frames:                          # same satellite, next orbit
                fields = granule.split('.')
                key = f"{key} #{fields[5] if len(fields) > 5 else granule}"
            frames[key] = pixels
    return dict(sorted(frames.items(), key=lambda kv: kv[1]['timestamp'].min()))


def pod_pixels(demo, metadata, podcode, window, fold=True):
    """Load the pixels of one pod's chunks, grouped by instrument.

    Works for either backend: the pod code prefixes the chunk *filename* in
    both layouts (hierarchical on local disk, flat on S3), so one substring
    test on ``group_path`` selects a pod's chunks either way.

    Parameters
    ----------
    demo : StarePodsDemo or LocalStarePodsDemo
        Used only for its ``download_and_analyze``.
    metadata : pandas.DataFrame
        Metadata rows to select from — pre-filter by ``period`` so this stays
        small.
    podcode : str
        The pod to load.
    window : tuple of pandas.Timestamp
        ``(start, end)``; pixels outside it are dropped. Keeps a *different*
        pass of the same instrument over the same pod from being drawn as if
        it were part of the rendezvous.
    fold : bool, optional
        When True (default) scan groups are merged per instrument
        (``GMI_S1`` + ``GMI_S2`` → ``'GMI'``); when False the keys stay the
        per-swath dataset names, for callers that want the per-swath split.

    Returns
    -------
    dict
        ``{instrument: DataFrame}`` (or ``{dataset: DataFrame}`` with
        ``fold=False``) with ``lat``/``lon``/``timestamp``.
    """
    rows = metadata[metadata['group_path'].str.contains(f"/{podcode}-", regex=False)]
    return chunk_pixels(demo, rows, window, fold=fold)


LEGEND_MARKER_SIZE = 7
POINT_COLOR = '#911eb4'   # a place marked on a map — purple, no instrument uses it
FADED_COLOR = '#8c8c8c'   # a swath drawn for context only (not in the rendezvous)
COVER_COLOR = '#7570b3'   # a region's STARE cover pods


def _swath_legend(passes, members=None):
    """Legend handles for a ``{label: pixels}`` dict, in order of arrival and
    all the same size: the scatter markers themselves are sized by density
    (a dense swath draws small so a sparse one stays visible), and a legend
    that inherited those sizes read as if the instruments had different
    footprints. With ``members``, a label outside it is drawn faded and
    marked "(context)"."""
    from matplotlib.lines import Line2D
    by_arrival = sorted(passes, key=lambda k: passes[k]['timestamp'].min())
    return [Line2D([], [], marker='o', linestyle='', color=_swath_color(label, members),
                   markersize=LEGEND_MARKER_SIZE,
                   label=label if members is None or label in members else f"{label} (context)")
            for label in by_arrival]


def _swath_color(label, members=None):
    """Instrument colour, or the faded grey for a swath outside ``members``."""
    if members is not None and label not in members:
        return FADED_COLOR
    return _color(label)


def plot_rendezvous(podcode, passes, meeting, dt, figsize=(15, 6.5), title=None,
                    region=None, region_label='region', point=None, point_label='point',
                    members=None, shade_window=False):
    """One pod, zoomed: the swaths that meet there (left) and when (right).

    Parameters
    ----------
    podcode : str
        The pod being drawn; its trixel is outlined on the map.
    passes : dict
        ``{instrument: DataFrame}`` from :func:`pod_pixels`.
    meeting : pandas.Timestamp
        When the rendezvous completes (the last arrival).
    dt : pandas.Timedelta
        The coincidence window the sweep used.
    figsize : tuple, optional
        Figure size in inches.
    title : str, optional
        Replaces the default "A n-way rendezvous in pod …" headline — for a
        figure that draws *every* pass over a pod in a span, not only the
        ones that rendezvous; the time panel then names the span rather
        than Δt.
    region : shapely geometry, optional
        A region of interest (a state, say) drawn as a dashed outline with
        faint state borders; the map widens to hold both it and the pod.
    region_label : str, optional
        Its legend text.
    point : tuple of float, optional
        A place to mark — ``(lon, lat)`` — drawn as a hollow circle in
        :data:`POINT_COLOR` and named only in the legend (no text on
        the map).
    point_label : str, optional
        Its legend text.
    members : iterable of str, optional
        The labels that take part in the rendezvous. The others are drawn
        in :data:`FADED_COLOR` on both panels and marked "(context)" in the
        legend, so a figure of every pass over a pod still reads as one
        rendezvous plus its neighbours.
    shade_window : bool, optional
        Shade ``[meeting − dt, meeting]`` on the time axis — the Δt before
        the last arrival, inside which every earlier member must have ended
        (or still be running) for it to count.

    Returns
    -------
    matplotlib.figure.Figure

    Raises
    ------
    ValueError
        If ``passes`` is empty.
    """
    if not passes:
        raise ValueError(f"no pixels to plot for pod {podcode}")

    minutes = int(dt.total_seconds() // 60)
    fig = plt.figure(figsize=figsize)

    # ---- left: space -------------------------------------------------------
    ax = fig.add_subplot(1, 2, 1, projection=ccrs.PlateCarree())
    # Densest swath first so sparser ones stay visible on top, but keep the
    # markers small and semi-transparent throughout: a 2,500-pixel sliver drawn
    # boldly will otherwise hide the 35,000-pixel swath underneath it.
    members = None if members is None else set(members)
    # faded (context) swaths go underneath the members whatever their density
    by_density = sorted(passes, key=lambda k: (members is None or k in members, -len(passes[k])))
    for rank, instrument in enumerate(by_density):
        pixels = passes[instrument]
        faded = members is not None and instrument not in members
        ax.scatter(pixels['lon'], pixels['lat'],
                   s=(1.2, 2.5, 4.0, 5.5)[min(rank, 3)],
                   alpha=0.5 if faded else (0.45, 0.55, 0.65, 0.75)[min(rank, 3)],
                   color=_swath_color(instrument, members), label=instrument, zorder=2 + rank,
                   transform=ccrs.PlateCarree())
    # Pods are triangles of wildly varying shape — a polar one spans tens of
    # degrees of longitude but only a few of latitude. Let the panel fill its
    # box rather than preserving 1:1 degrees, or such a pod renders as an
    # unreadable sliver.
    ax.set_aspect('auto')
    trixel = pod_trixels([podcode])
    ax.add_geometries(trixel, crs=ccrs.PlateCarree(),
                      facecolor='none', edgecolor='black', linewidth=2, zorder=10)
    ax.add_feature(cfeature.LAND, facecolor='#f2f2f2')
    ax.add_feature(cfeature.COASTLINE, linewidth=0.5)
    handles = _swath_legend(passes, members)
    if region is not None:
        from matplotlib.lines import Line2D
        ax.add_geometries([region], crs=ccrs.PlateCarree(), facecolor='none',
                          edgecolor='black', linestyle='--', linewidth=1.6, zorder=9)
        ax.add_feature(cfeature.STATES.with_scale('50m'), linewidth=0.3,
                       edgecolor='#9a9a9a')
        # hold both the pod and the region, with a little air around them
        bounds = pd.DataFrame([trixel.total_bounds, region.bounds])
        lon_min, lat_min = bounds[[0, 1]].min()
        lon_max, lat_max = bounds[[2, 3]].max()
        ax.set_extent([lon_min - 0.5, lon_max + 0.5, lat_min - 0.5, lat_max + 0.5],
                      crs=ccrs.PlateCarree())
        handles.append(Line2D([], [], color='black', linestyle='--', label=region_label))
    if point is not None:
        _mark_point(ax, point, point_label, handles)
    ax.gridlines(draw_labels=True, linewidth=0.3)
    # with a region the map widens westward; the lower left (ocean off the
    # Carolinas here) is the one corner with neither pod nor region in it
    ax.legend(handles=handles, loc='lower left' if region is not None else 'upper right',
              fontsize=9)
    ax.set_title(f"Where — pod {podcode} is one {POD_LEVEL_LABEL} trixel")

    # ---- right: time -------------------------------------------------------
    ax2 = fig.add_subplot(1, 2, 2)
    by_arrival = sorted(passes, key=lambda k: passes[k]['timestamp'].min())
    for row, instrument in enumerate(by_arrival):
        stamps = passes[instrument]['timestamp']
        start, end = mdates.date2num(stamps.min()), mdates.date2num(stamps.max())
        ax2.barh(row, max(end - start, 1e-4), left=start, height=0.45,
                 color=_swath_color(instrument, members))
        ax2.text(start, row + 0.42,
                 f"{stamps.min().strftime('%H:%M:%S')}–{stamps.max().strftime('%H:%M:%S')}",
                 fontsize=9, va='bottom')
        ax2.text(start, row, f"{instrument} ", ha='right', va='center',
                 fontsize=10, fontweight='bold')
    ax2.axvline(mdates.date2num(meeting), color='black', linestyle='--', linewidth=1.2)
    if shade_window:
        ax2.axvspan(mdates.date2num(meeting - dt), mdates.date2num(meeting),
                    color='#ffe08a', alpha=0.35, zorder=0,
                    label=f"Δt = {minutes} min before the last arrival")
        ax2.legend(loc='lower right', fontsize=9, frameon=False)
    first = min(p['timestamp'].min() for p in passes.values())
    last = max(p['timestamp'].max() for p in passes.values())
    if last - first < pd.Timedelta(minutes=20):
        # a few minutes of passes: minute ticks labelled to the second, so the
        # dashed arrival does not appear to sit beside the wrong minute mark
        ax2.xaxis.set_major_locator(mdates.MinuteLocator(interval=1))
        ax2.xaxis.set_major_formatter(mdates.DateFormatter('%H:%M:%S'))
    else:
        if last - first < pd.Timedelta(hours=6):
            ax2.xaxis.set_major_locator(mdates.MinuteLocator(byminute=[0, 30]))
        ax2.xaxis.set_major_formatter(mdates.DateFormatter('%H:%M'))
    # Frame the passes themselves rather than the sweep's look-back window —
    # the [meeting − Δt, meeting] eligibility band is the kernel's
    # bookkeeping, and drawing it invites misreading (it holds the earlier
    # passes' *ends*, never whole passes). The pad leaves room for the
    # right-aligned instrument labels left of the earliest bar.
    pad = max((last - first) * 0.12, pd.Timedelta(seconds=45))
    ax2.set_xlim(mdates.date2num(first - pad), mdates.date2num(last + pad))
    ax2.set_ylim(-0.8, len(passes) - 0.1)
    ax2.set_yticks([])
    ax2.set_xlabel(f"{meeting.date()} UTC")
    if title is None:
        ax2.set_title(f"When — all {len(passes)} passes within Δt = {minutes} min\n"
                      f"last arrival {meeting.strftime('%H:%M:%S')} (dashed)")
        fig.suptitle(f"A {len(passes)}-instrument conjunction in pod {podcode}: "
                     f"same pod, and within Δt of each other", fontsize=13)
    else:
        ax2.set_title(f"When — the {len(passes)} passes over the pod\n"
                      f"last arrival of the conjunction {meeting.strftime('%H:%M:%S')} (dashed)")
        fig.suptitle(title, fontsize=13)
    fig.tight_layout()
    return fig


def _mark_point(ax, point, label, handles):
    """A hollow circle in :data:`POINT_COLOR` at ``(lon, lat)``, plus its
    legend handle — no text is written on the map."""
    from matplotlib.lines import Line2D
    lon, lat = point
    ax.scatter([lon], [lat], s=110, facecolors='none', edgecolors=POINT_COLOR,
               linewidths=2, zorder=11, transform=ccrs.PlateCarree())
    handles.append(Line2D([], [], marker='o', linestyle='', markerfacecolor='none',
                          markeredgecolor=POINT_COLOR, markeredgewidth=1.6,
                          markersize=LEGEND_MARKER_SIZE + 2, label=label))


def _draw_region_box(ax, bbox, highlight_pod, region=None, cover_pods=None):
    """The dashed region — its outline when ``region`` is a geometry, else
    the bbox — the region's cover pods outlined in :data:`COVER_COLOR` when
    given, and (optionally) the highlighted pod's trixel."""
    if cover_pods:
        ax.add_geometries(pod_trixels(sorted(set(cover_pods))), crs=ccrs.PlateCarree(),
                          facecolor='none', edgecolor=COVER_COLOR, linewidth=1.4, zorder=6)
    if region is not None:
        ax.add_geometries([region], crs=ccrs.PlateCarree(), facecolor='none',
                          edgecolor='black', linestyle='--', linewidth=1.6,
                          zorder=6)
    else:
        lon_min, lat_min, lon_max, lat_max = bbox
        ax.plot([lon_min, lon_max, lon_max, lon_min, lon_min],
                [lat_min, lat_min, lat_max, lat_max, lat_min],
                color='black', linestyle='--', linewidth=1.6,
                transform=ccrs.PlateCarree(), zorder=6)
    if highlight_pod is not None:
        ax.add_geometries(pod_trixels([highlight_pod]), crs=ccrs.PlateCarree(),
                          facecolor='none', edgecolor='black', linewidth=2,
                          zorder=7)


def plot_region_cover(bbox, cover_sids, spatial_only, highlight_pod=None,
                      figsize=(9, 6.5), region=None, region_label='region (bbox)',
                      point=None, point_label='point'):
    """The spatial half of a region query: region → STARE cover → pods.

    The region (dashed — a bounding box, or the outline of ``region``), the
    STARE cover it becomes (outlined trixels), and — filled — the cover pods
    that actually hold data.

    Parameters
    ----------
    bbox : tuple or None
        ``(lon_min, lat_min, lon_max, lat_max)`` of the region; may be
        ``None`` when ``region`` is given.
    cover_sids : sequence of int
        The STARE cover of the bbox.
    spatial_only : pandas.DataFrame
        The spatially-matching metadata rows (for the data-holding pods).
    highlight_pod : str, optional
        A pod to outline in black (the 4-way pod, in the demo).
    figsize : tuple, optional
        Figure size in inches.
    region : shapely geometry, optional
        An arbitrary region (a state, say) drawn as a dashed outline in place
        of the bbox.
    region_label : str, optional
        Legend text for the dashed region.
    point : tuple of float, optional
        A place to mark — ``(lon, lat)`` — as a hollow circle in
        :data:`POINT_COLOR`, named in the legend only.
    point_label : str, optional
        Its legend text.

    Returns
    -------
    matplotlib.figure.Figure
    """
    from matplotlib.lines import Line2D
    from matplotlib.patches import Patch

    fig = plt.figure(figsize=figsize)
    ax = fig.add_subplot(1, 1, 1, projection=ccrs.PlateCarree())
    # Cover vs data-holding pods must differ in *form*, not just opacity —
    # in a demo where every cover pod holds data the two layers coincide
    # exactly, and one shade of purple on top of another is invisible.
    cover_pods = sorted({sid_to_podcode(int(s)) for s in cover_sids})
    cover_geo = pod_trixels(cover_pods)
    ax.add_geometries(cover_geo, crs=ccrs.PlateCarree(), facecolor='none',
                      edgecolor='#7570b3', linewidth=1.4)
    data_pods = sorted(set(spatial_only['podcode']))
    ax.add_geometries(pod_trixels(data_pods), crs=ccrs.PlateCarree(),
                      facecolor='#7570b3', alpha=0.22, edgecolor='none')
    _draw_region_box(ax, bbox, highlight_pod, region=region)
    ax.add_feature(cfeature.LAND, facecolor='#f2f2f2')
    ax.add_feature(cfeature.COASTLINE, linewidth=0.5)
    if region is not None:
        ax.add_feature(cfeature.STATES.with_scale('50m'), linewidth=0.3,
                       edgecolor='#9a9a9a')
    ax.gridlines(draw_labels=True, linewidth=0.3)
    gx_min, gy_min, gx_max, gy_max = cover_geo.total_bounds
    ax.set_extent([gx_min - 2, gx_max + 2, gy_min - 2, gy_max + 2],
                  crs=ccrs.PlateCarree())
    ax.set_aspect('auto')
    handles = [
        Line2D([], [], color='black', linestyle='--', label=region_label),
        Patch(facecolor='none', edgecolor='#7570b3', linewidth=1.4,
              label=f'STARE cover — {len(cover_pods)} {POD_LEVEL_LABEL} trixels (outline)'),
        Patch(facecolor='#7570b3', alpha=0.22, edgecolor='none',
              label=f'cover pods holding data — {len(data_pods)} (filled)'),
    ]
    if highlight_pod is not None:
        handles.append(Patch(facecolor='none', edgecolor='black', linewidth=2,
                             label=f'pod {highlight_pod}'))
    if point is not None:
        _mark_point(ax, point, point_label, handles)
    ax.legend(handles=handles, loc='lower left', fontsize=9)
    ax.set_title("Where — the region becomes a STARE cover")
    fig.tight_layout()
    return fig


def plot_region_result(passes, spatial_only, window, bbox, highlight_pod=None,
                       figsize=(15, 10.5), fold=True, region=None, subject='chunks',
                       cover_pods=None):
    """The result of a region query: its data elements above its time spans.

    Top: the pixels of the chunks that survive both filters, per instrument
    (density-ranked markers, as in :func:`plot_rendezvous` — the data extends
    past the bbox because chunks are pod-level). Bottom: every chunk the
    *spatial* query selected on the time axis; the window is the shaded
    band, and chunks that do not overlap it are hatched out — the same
    region visited at the wrong time of day.

    Parameters
    ----------
    passes : dict
        ``{instrument: DataFrame}`` from :func:`chunk_pixels` on the
        both-filters result.
    spatial_only : pandas.DataFrame
        The spatially-matching metadata rows (``Dataset``/``podcode``/
        ``t_start``/``t_end``).
    window : tuple of pandas.Timestamp
        ``(start, end)`` — the temporal criterion.
    bbox : tuple
        ``(lon_min, lat_min, lon_max, lat_max)`` of the region.
    highlight_pod : str, optional
        A pod to outline in black.
    figsize : tuple, optional
        Figure size in inches.
    fold : bool, optional
        ``True`` (default) merges each instrument's scan groups into one
        timeline row labelled by instrument; ``False`` keeps one row per
        scan group (``Dataset``), labelled ``GMI_S1`` etc. — pair it with a
        ``passes`` dict from ``chunk_pixels(..., fold=False)``.
    region : shapely geometry, optional
        Drawn as a dashed outline in place of the bbox (see
        :func:`plot_region_cover`).
    subject : str, optional
        What ``spatial_only`` counts, for the headline — e.g.
        ``'first-scan-group chunks of the query day'`` when the caller has
        pre-filtered to one scan group and one day, so the figure's counts
        are not mistaken for the query's full answer.

    Returns
    -------
    matplotlib.figure.Figure
    """
    from matplotlib.patches import Patch

    label_of = fold_instrument if fold else (lambda dataset: dataset)
    start, end = window
    t_start = pd.to_datetime(spatial_only['t_start'])
    t_end = pd.to_datetime(spatial_only['t_end'])
    kept_mask = (t_start <= end) & (t_end >= start)   # closed-overlap, as the loaders
    n_kept, n_dropped = int(kept_mask.sum()), int((~kept_mask).sum())

    fig = plt.figure(figsize=figsize)
    # Map on top at full width, timeline below. A region spans tens of
    # degrees; squeezed into a half-width panel its swaths fuse into solid
    # blocks, so give the map the whole row and use finer markers than the
    # single-pod figure — the scan-line texture is the picture.
    grid = fig.add_gridspec(2, 1, height_ratios=[2.1, 1.0])

    # ---- top: space — the returned data elements ---------------------------
    ax = fig.add_subplot(grid[0], projection=ccrs.PlateCarree())
    by_density = sorted(passes, key=lambda k: -len(passes[k]))
    for rank, instrument in enumerate(by_density):
        pixels = passes[instrument]
        ax.scatter(pixels['lon'], pixels['lat'],
                   s=(0.5, 1.2, 2.2, 3.5)[min(rank, 3)],
                   alpha=(0.55, 0.6, 0.65, 0.7)[min(rank, 3)],
                   color=_color(instrument), label=instrument, zorder=2 + rank,
                   transform=ccrs.PlateCarree())
    _draw_region_box(ax, bbox, highlight_pod, region=region, cover_pods=cover_pods)
    ax.add_feature(cfeature.LAND, facecolor='#f2f2f2')
    ax.add_feature(cfeature.COASTLINE, linewidth=0.5)
    if region is not None:
        ax.add_feature(cfeature.STATES.with_scale('50m'), linewidth=0.3,
                       edgecolor='#9a9a9a')
    ax.gridlines(draw_labels=True, linewidth=0.3)
    if passes:
        lons = pd.concat([p['lon'] for p in passes.values()])
        lats = pd.concat([p['lat'] for p in passes.values()])
        ax.set_extent([lons.min() - 2, lons.max() + 2,
                       lats.min() - 2, lats.max() + 2], crs=ccrs.PlateCarree())
    ax.set_aspect('auto')
    if passes:
        handles = _swath_legend(passes)
        if cover_pods:
            from matplotlib.patches import Patch
            handles.append(Patch(facecolor='none', edgecolor=COVER_COLOR, linewidth=1.4,
                                 label=f"the region's {len(set(cover_pods))} cover pods"))
        if highlight_pod is not None:
            from matplotlib.patches import Patch
            handles.append(Patch(facecolor='none', edgecolor='black', linewidth=2,
                                 label=f'pod {highlight_pod}'))
        ax.legend(handles=handles, loc='upper right', fontsize=9)
    ax.set_title("Where — the data elements the query returns")

    # ---- bottom: time — every spatially-selected chunk ---------------------
    ax2 = fig.add_subplot(grid[1])
    labels = spatial_only['Dataset'].map(label_of)
    order = sorted(set(labels), key=lambda i: (t_start[labels == i].min(), i))
    for row, instrument in enumerate(order):
        sub = labels == instrument
        for s, e, keep in zip(t_start[sub], t_end[sub], kept_mask[sub]):
            s_num, e_num = mdates.date2num(s), mdates.date2num(e)
            if keep:
                ax2.barh(row, max(e_num - s_num, 5e-4), left=s_num,
                         height=0.45, color=_color(instrument), alpha=0.6,
                         linewidth=0)
            else:
                # Dropped chunks differ in *form* from the flat window band:
                # hatched, with a hard outline.
                ax2.barh(row, max(e_num - s_num, 5e-4), left=s_num,
                         height=0.45, facecolor='#dfe2e8',
                         edgecolor='#6b7280', hatch='///', linewidth=0.8)
    ax2.axvspan(mdates.date2num(start), mdates.date2num(end), color='0.90',
                zorder=0)
    for edge in (start, end):
        ax2.axvline(mdates.date2num(edge), color='black', linestyle='--',
                    linewidth=1.1)
    ax2.xaxis.set_major_locator(mdates.HourLocator(interval=1))
    ax2.xaxis.set_major_formatter(mdates.DateFormatter('%H:%M'))
    # The frame must hold the whole window, not just the chunks — a window
    # edge clipped at the axis boundary reads as if the band never closed.
    left = min(t_start.min(), start)
    right = max(t_end.max(), end)
    pad = (right - left) * 0.06
    ax2.set_xlim(mdates.date2num(left - pad * 2.2),
                 mdates.date2num(right + pad))
    ax2.set_ylim(-0.8, len(order) - 0.2)
    # Name the whole row on the axis: a label pinned to the earliest chunk
    # sits beside the dropped cluster and leaves the kept one anonymous.
    ax2.set_yticks(range(len(order)))
    ax2.set_yticklabels(order, fontsize=10, fontweight='bold')
    ax2.set_xlabel(f"{start.date()} UTC")
    ax2.legend(handles=[
        Patch(facecolor='0.90', label='the query period'),
        Patch(facecolor='#dfe2e8', edgecolor='#6b7280', hatch='///',
              linewidth=0.8,
              label=f'outside the period — {n_dropped} chunks'),
    ], loc='upper left', fontsize=9)
    ax2.set_title("When — each spatially-selected chunk's time span")

    fig.suptitle(
        f"Space picks {len(spatial_only)} {subject} in "
        f"{spatial_only['podcode'].nunique()} pods; the period keeps "
        f"{n_kept} and excludes {n_dropped}", fontsize=13)
    fig.tight_layout()
    return fig
