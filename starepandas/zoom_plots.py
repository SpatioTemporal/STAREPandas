"""Figures for the high-resolution demo (:mod:`starepandas.zoom`).

The store answers at QL4; these figures show what the downloaded data
elements look like once they are analysed at a finer level:

* :func:`plot_cover_levels` — a region's STARE cover at several levels.
* :func:`plot_trixel_conjunctions` — which fine trixels two or three
  instruments really observed together.
* :func:`plot_zoom_ladder` — the same data elements averaged at several
  levels.
* :func:`plot_matchup` — two instruments compared trixel by trixel.
* :func:`plot_element_closeup` — each instrument's data elements at their own
  index level, around a place.

Every function takes already-loaded frames and returns a Matplotlib
``Figure``; none touches the catalog or the object store.
"""

import cartopy.crs as ccrs
import cartopy.feature as cfeature
import matplotlib.patheffects as patheffects
import matplotlib.pyplot as plt
import numpy as np
import pystare
from matplotlib.collections import PolyCollection
from matplotlib.colors import Normalize, TwoSlopeNorm
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

from starepandas import zoom
from starepandas.demo_plots import COVER_COLOR, sid_trixels

#: Fill colours for "n instruments observed this trixel together", n = 1..4.
CONJUNCTION_COLORS = {1: '#d9d9d9', 2: '#9ecae1', 3: '#08519c', 4: '#54278f'}
#: The marked place (Washington D.C. in the demo): yellow, always with a black
#: edge so it stays visible on white and on the yellow end of ``VALUE_CMAP``.
PLACE_COLOR = '#ffd400'
#: Frame and label background of a highlighted row of panels.
HIGHLIGHT_EDGE, HIGHLIGHT_FILL = '#d99a00', '#ffe58a'
VALUE_CMAP = 'viridis'
DIFFERENCE_CMAP = 'RdBu_r'
_PC = ccrs.PlateCarree()


def level_label(level):
    """``'QL10 (≈ 10 km)'`` — a level with its rough trixel edge."""
    return f"QL{level} (≈ {pystare.spatial_scale_km(level):.0f} km)"


def _rings(sids):
    """Exterior rings (N×2 lon/lat arrays) of the trixels of ``sids``."""
    rings = []
    for geometry in sid_trixels(sids):
        parts = geometry.geoms if geometry.geom_type == 'MultiPolygon' else [geometry]
        rings.append([np.asarray(part.exterior.coords) for part in parts])
    return rings


def _fill_trixels(ax, sids, values=None, cmap=VALUE_CMAP, norm=None, colors=None,
                  edgecolor='none', linewidth=0.0, alpha=1.0, zorder=3):
    """Draw trixels filled by ``values`` (through ``cmap``/``norm``) or by
    explicit ``colors``; returns the collection."""
    verts, picked = [], []
    for i, parts in enumerate(_rings(sids)):
        for ring in parts:
            verts.append(ring)
            picked.append(i)
    collection = PolyCollection(verts, transform=_PC, edgecolors=edgecolor,
                                linewidths=linewidth, alpha=alpha, zorder=zorder)
    if values is not None:
        collection.set_array(np.asarray(values, dtype=float)[picked])
        collection.set_cmap(cmap)
        collection.set_norm(norm)
    elif colors is not None:
        collection.set_facecolor([colors[i] for i in picked])
    else:
        collection.set_facecolor('none')
    ax.add_collection(collection)
    return collection


def _base_map(ax, extent, scale='50m'):
    ax.set_extent(list(extent), crs=_PC)
    ax.add_feature(cfeature.COASTLINE.with_scale(scale), linewidth=0.5, zorder=5)
    ax.set_aspect('auto')


def _outline(ax, region, color='black', linestyle='-', linewidth=1.3, zorder=6):
    ax.add_geometries([region], crs=_PC, facecolor='none', edgecolor=color,
                      linestyle=linestyle, linewidth=linewidth, zorder=zorder)


def _point(ax, point):
    lon, lat = point
    ax.scatter([lon], [lat], s=75, facecolors=PLACE_COLOR, edgecolors='black',
               linewidths=1.3, zorder=8, transform=_PC)


def _corner_text(ax, text, fontsize=11):
    """A boxed note in the top-left corner of a panel."""
    ax.text(0.02, 0.97, text, transform=ax.transAxes, va='top', ha='left',
            fontsize=fontsize, zorder=9,
            bbox=dict(facecolor='white', alpha=0.88, edgecolor='0.7', boxstyle='round,pad=0.3'))


def _region_handles(region_label, point, point_label):
    handles = [Line2D([], [], color='black', linewidth=1.3, label=region_label)]
    if point is not None:
        handles.append(Line2D([], [], marker='o', linestyle='', markerfacecolor=PLACE_COLOR,
                              markeredgecolor='black', markeredgewidth=1.2,
                              markersize=8, label=point_label))
    return handles


def _padded_extent(region, pad):
    x0, y0, x1, y1 = region.bounds
    return (x0 - pad, x1 + pad, y0 - pad, y1 + pad)


def plot_cover_levels(region, levels, region_label='region', point=None,
                      point_label='point', pad=1.0, figsize=None):
    """A region's STARE cover at several levels, side by side.

    Each panel's top-left corner gives the level's rough trixel edge and the
    number of trixels in the cover. A cover may mix levels: ``QL10`` means
    "down to QL10", with larger trixels where they fit inside the region.

    Parameters
    ----------
    region : shapely Polygon or MultiPolygon
        The region of interest (lon/lat degrees).
    levels : sequence of int
        Cover levels, one panel each.
    region_label, point, point_label
        Legend text for the outline and an optional marked ``(lon, lat)``.
    pad : float
        Degrees of margin around the region; the coarse covers run past it.
    figsize : tuple, optional

    Returns
    -------
    matplotlib.figure.Figure
    """
    levels = list(levels)
    fig, axes = plt.subplots(1, len(levels), figsize=figsize or (5.2 * len(levels), 4.6),
                             subplot_kw={'projection': _PC}, squeeze=False)
    extent = _padded_extent(region, pad)
    for ax, level in zip(axes[0], levels):
        cover = zoom.region_cover(region, level)
        _base_map(ax, extent)
        _fill_trixels(ax, cover, colors=[COVER_COLOR] * len(cover), alpha=0.22,
                      edgecolor=COVER_COLOR, linewidth=0.7)
        _outline(ax, region)
        if point is not None:
            _point(ax, point)
        ax.set_title(f"STARE cover at QL{level}", fontsize=12)
        _corner_text(ax, f"QL{level} ≈ {pystare.spatial_scale_km(level):.0f} km\n"
                         f"{len(cover):,} trixels")
    handles = [Patch(facecolor=COVER_COLOR, alpha=0.3, edgecolor=COVER_COLOR,
                     label='STARE cover')] + _region_handles(region_label, point, point_label)
    fig.legend(handles=handles, loc='lower center', ncol=len(handles), fontsize=10,
               frameon=False)
    fig.suptitle(f"The cover of {region_label} tightens as the level rises", fontsize=13)
    fig.tight_layout(rect=(0, 0.07, 1, 1))
    return fig


def plot_trixel_conjunctions(panels, level, region, region_label='region', point=None,
                             point_label='point', pad=0.6, figsize=None, title=None):
    """Fine trixels coloured by how many instruments observed them together.

    The legend sits in the top-left corner of the first panel, most
    instruments first.

    Parameters
    ----------
    panels : dict
        ``{panel title: Series}`` — each Series as returned by
        :func:`starepandas.zoom.trixel_conjunctions` (trixel index → number
        of instruments within the window).
    level : int
        The level of those trixels (for the title only).
    region, region_label, point, point_label, pad, figsize
        As for :func:`plot_cover_levels`.
    title : str, optional
        Figure title.

    Returns
    -------
    matplotlib.figure.Figure
    """
    fig, axes = plt.subplots(1, len(panels), figsize=figsize or (6.4 * len(panels), 4.8),
                             subplot_kw={'projection': _PC}, squeeze=False)
    extent = _padded_extent(region, pad)
    seen = set()
    for ax, (panel_title, counts) in zip(axes[0], panels.items()):
        _base_map(ax, extent)
        if len(counts):
            n = counts.to_numpy()
            seen.update(int(v) for v in np.unique(n))
            _fill_trixels(ax, counts.index.to_numpy(),
                          colors=[CONJUNCTION_COLORS.get(int(v), CONJUNCTION_COLORS[4]) for v in n],
                          edgecolor='white', linewidth=0.3)
        _outline(ax, region)
        if point is not None:
            _point(ax, point)
        ax.set_title(panel_title, fontsize=11)
    handles = [Patch(facecolor=CONJUNCTION_COLORS[n],
                     label='1 instrument' if n == 1 else f'{n} instruments')
               for n in sorted(seen, reverse=True)] + _region_handles(region_label, point, point_label)
    legend = axes[0, 0].legend(handles=handles, loc='upper left', fontsize=10, framealpha=0.95)
    legend.set_zorder(9)
    fig.suptitle(title or f"Instruments observing each {level_label(level)} trixel together",
                 fontsize=13)
    fig.tight_layout()
    return fig


def plot_zoom_ladder(rows, levels, region, region_label='region', point=None,
                     point_label='point', value_label='value', vmin=None, vmax=None,
                     pad=0.4, figsize=None, title=None, highlight=None):
    """The same data elements averaged at several levels.

    Laid out as a table: levels across the top, swaths down the side, and in
    each panel's corner the number of trixels with the average number of data
    elements they hold.

    Parameters
    ----------
    rows : dict
        ``{row label: (frame, value column)}`` — one row of panels per swath.
    levels : sequence of int
        One column of panels per level.
    region, region_label, point, point_label, pad, figsize
        As for :func:`plot_cover_levels`.
    value_label : str
        Colour-bar label.
    vmin, vmax : float, optional
        Colour range; defaults to the 2nd–98th percentile of all values.
    title : str, optional
        Figure title.
    highlight : str, optional
        Row label whose panels are framed and whose label is tinted.

    Returns
    -------
    matplotlib.figure.Figure
    """
    levels = list(levels)
    if highlight is not None and highlight not in rows:
        raise KeyError(f"highlight {highlight!r} is not among the rows")
    if vmin is None or vmax is None:
        values = np.concatenate([frame[col].to_numpy(dtype=float) for frame, col in rows.values()])
        values = values[np.isfinite(values)]
        lo, hi = np.percentile(values, [2, 98]) if len(values) else (0.0, 1.0)
        vmin = lo if vmin is None else vmin
        vmax = hi if vmax is None else vmax
    norm = Normalize(vmin, vmax)
    fig, axes = plt.subplots(len(rows), len(levels),
                             figsize=figsize or (4.3 * len(levels) + 0.8, 3.3 * len(rows) + 0.6),
                             subplot_kw={'projection': _PC}, squeeze=False,
                             constrained_layout=True)
    extent = _padded_extent(region, pad)
    mappable = None
    for i, (label, (frame, column)) in enumerate(rows.items()):
        for j, level in enumerate(levels):
            ax = axes[i, j]
            stats = zoom.trixel_stats(frame, level, column)
            _base_map(ax, extent)
            if len(stats):
                mappable = _fill_trixels(ax, stats.index.to_numpy(), stats['mean'].to_numpy(),
                                         norm=norm,
                                         edgecolor='white' if level <= 8 else 'none',
                                         linewidth=0.3 if level <= 8 else 0.0)
            _outline(ax, region)
            if point is not None:
                _point(ax, point)
            per = float(stats['n'].mean()) if len(stats) else 0.0
            _corner_text(ax, f"{len(stats):,} trixels\naverage "
                             f"{per:,.{0 if per >= 10 else 1}f} data elements", fontsize=10.5)
            if i == 0:
                ax.set_title(level_label(level), fontsize=12.5, fontweight='bold')
            if j == 0:
                ax.text(-0.04, 0.5, label, transform=ax.transAxes, rotation=90, va='center',
                        ha='right', fontsize=13, fontweight='bold',
                        bbox=dict(facecolor=HIGHLIGHT_FILL if label == highlight else 'none',
                                  edgecolor='none'))
            if label == highlight:
                for spine in ax.spines.values():
                    spine.set_edgecolor(HIGHLIGHT_EDGE)
                    spine.set_linewidth(2.8)
    if mappable is not None:
        fig.colorbar(mappable, ax=axes, shrink=0.8, pad=0.01,
                     extend='both').set_label(value_label)
    handles = _region_handles(region_label, point, point_label)
    fig.legend(handles=handles, loc='outside lower center', ncol=len(handles), fontsize=10,
               frameon=False)
    if title:
        fig.suptitle(title, fontsize=13)
    return fig


def plot_matchup(matched, labels, map_level, region, region_label='region',
                 point=None, point_label='point', unit='K', pad=0.4, figsize=None,
                 title=None):
    """Two instruments compared trixel by trixel.

    One scatter panel per level (trixel means of the first instrument against
    the second, with the 1:1 line) and a map of the difference at
    ``map_level``.

    Parameters
    ----------
    matched : dict
        ``{level: frame}`` — each frame a :func:`starepandas.zoom.matchup`
        result.
    labels : tuple of str
        ``(a, b)`` axis names for the two instruments.
    map_level : int
        The level whose differences are mapped (must be a key of ``matched``).
    region, region_label, point, point_label, pad, figsize
        As for :func:`plot_cover_levels`.
    unit : str
        Unit of the compared quantity.
    title : str, optional
        Figure title.

    Returns
    -------
    matplotlib.figure.Figure
    """
    if map_level not in matched:
        raise KeyError(f"map_level {map_level} is not among the matched levels")
    a_label, b_label = labels
    levels = list(matched)
    fig = plt.figure(figsize=figsize or (4.1 * len(levels) + 5.6, 4.6))
    grid = fig.add_gridspec(1, len(levels) + 1, width_ratios=[1] * len(levels) + [1.45])
    values = np.concatenate([np.r_[m['a'].to_numpy(), m['b'].to_numpy()] for m in matched.values()])
    values = values[np.isfinite(values)]
    lo, hi = (values.min() - 2, values.max() + 2) if len(values) else (0, 1)
    for k, level in enumerate(levels):
        ax = fig.add_subplot(grid[k])
        frame = matched[level]
        summary = zoom.matchup_summary(frame)
        ax.plot([lo, hi], [lo, hi], color='0.5', linewidth=1, zorder=1)
        ax.scatter(frame['b'], frame['a'], s=max(4, 60 / np.sqrt(max(len(frame), 1))),
                   color='#1f4e79', alpha=0.55, linewidths=0, zorder=2)
        ax.set_xlim(lo, hi)
        ax.set_ylim(lo, hi)
        ax.set_aspect('equal')
        ax.set_xlabel(f"{b_label} ({unit})")
        if k == 0:
            ax.set_ylabel(f"{a_label} ({unit})")
        r = summary['correlation']
        ax.set_title(f"{level_label(level)}\n{summary['trixels']:,} matched trixels"
                     + ("" if np.isnan(r) else f", r = {r:.2f}"), fontsize=10.5)
        ax.grid(True, linewidth=0.3)
    ax = fig.add_subplot(grid[len(levels)], projection=_PC)
    frame = matched[map_level]
    _base_map(ax, _padded_extent(region, pad))
    spread = float(np.nanpercentile(np.abs(frame['difference']), 98)) if len(frame) else 1.0
    spread = max(spread, 1e-6)
    if len(frame):
        collection = _fill_trixels(ax, frame.index.to_numpy(), frame['difference'].to_numpy(),
                                   cmap=DIFFERENCE_CMAP,
                                   norm=TwoSlopeNorm(vmin=-spread, vcenter=0.0, vmax=spread))
        fig.colorbar(collection, ax=ax, shrink=0.8, pad=0.02).set_label(
            f"{a_label} − {b_label} ({unit})")
    _outline(ax, region)
    if point is not None:
        _point(ax, point)
    ax.legend(handles=_region_handles(region_label, point, point_label),
              loc='lower left', fontsize=8)
    ax.set_title(f"Difference at {level_label(map_level)}", fontsize=10.5)
    if title:
        fig.suptitle(title, fontsize=13)
    fig.tight_layout()
    return fig


def plot_element_closeup(panels, extent, place, place_label='place', cover=None,
                         cover_label='cover', value_label='value', vmin=None, vmax=None,
                         figsize=None, title=None):
    """Each instrument's data elements at their own index level.

    Every element is drawn as the trixel of its own STARE index — the trixel
    whose size matches the instrument's sampling — filled by its value, so a
    coarse-sampling instrument shows large triangles and a fine one small
    triangles over the same ground.

    Parameters
    ----------
    panels : dict
        ``{panel title: (frame, value column)}``, one panel each.
    extent : tuple
        ``(lon_min, lon_max, lat_min, lat_max)`` of every panel.
    place : shapely geometry
        Outline drawn on every panel (e.g. a city boundary).
    place_label : str
    cover : array-like of int, optional
        Trixel indices outlined on every panel (e.g. the place's cover).
    cover_label : str
    value_label : str
        Colour-bar label.
    vmin, vmax : float, optional
        Colour range; defaults to the 2nd–98th percentile of the values in view.
    figsize : tuple, optional
    title : str, optional

    Returns
    -------
    matplotlib.figure.Figure
    """
    lon0, lon1, lat0, lat1 = extent
    prepared, in_view = {}, []
    for label, (frame, column) in panels.items():
        # a margin of one degree keeps the large trixels that reach into view
        inside = frame[frame['lon'].between(lon0 - 1, lon1 + 1)
                       & frame['lat'].between(lat0 - 1, lat1 + 1)]
        table = (inside.assign(trixel=zoom.own_trixel(inside['sids'].to_numpy()))
                 .groupby('trixel')[column].mean().dropna())
        prepared[label] = (table, zoom.index_level(table.index.to_numpy()) if len(table) else [])
        seen = frame[frame['lon'].between(lon0, lon1) & frame['lat'].between(lat0, lat1)]
        in_view.append(seen[column].to_numpy(dtype=float))
    if vmin is None or vmax is None:
        values = np.concatenate(in_view or [np.array([])])
        values = values[np.isfinite(values)]
        lo, hi = np.percentile(values, [2, 98]) if len(values) else (0.0, 1.0)
        vmin = lo if vmin is None else vmin
        vmax = hi if vmax is None else vmax
    norm = Normalize(vmin, vmax)
    fig, axes = plt.subplots(1, len(panels), figsize=figsize or (5.0 * len(panels) + 0.8, 4.9),
                             subplot_kw={'projection': _PC}, squeeze=False,
                             constrained_layout=True)
    mappable = None
    for ax, (label, (table, levels)) in zip(axes[0], prepared.items()):
        _base_map(ax, extent, scale='10m')
        if len(table):
            mappable = _fill_trixels(ax, table.index.to_numpy(), table.to_numpy(), norm=norm,
                                     edgecolor='white', linewidth=0.5)
            span = (f"QL{min(levels)}" if min(levels) == max(levels)
                    else f"QL{min(levels)}–QL{max(levels)}")
            ax.set_title(f"{label}\ndata elements indexed at {span}", fontsize=10.5)
        else:
            ax.set_title(f"{label}\nno data elements in view", fontsize=10.5)
        if cover is not None and len(cover):
            _fill_trixels(ax, cover, edgecolor=COVER_COLOR, linewidth=1.1, zorder=6)
        _outline(ax, place, color='black', linewidth=4.0, zorder=7)
        _outline(ax, place, color=PLACE_COLOR, linewidth=2.2, zorder=7.1)
    handles = [Line2D([], [], color=PLACE_COLOR, linewidth=2.2, label=place_label,
                      path_effects=[patheffects.withStroke(linewidth=4.0, foreground='black')])]
    if cover is not None and len(cover):
        handles.append(Line2D([], [], color=COVER_COLOR, linewidth=1.1, label=cover_label))
    fig.legend(handles=handles, loc='outside lower center', ncol=len(handles), fontsize=10,
               frameon=False)
    if mappable is not None:
        fig.colorbar(mappable, ax=axes, shrink=0.8, pad=0.01,
                     extend='both').set_label(value_label)
    if title:
        fig.suptitle(title, fontsize=13)
    return fig
