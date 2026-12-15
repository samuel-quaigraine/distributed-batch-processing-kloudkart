"""Inline-SVG chart primitives for the profile report (standard library only).

Each chart returns one HTML string: the SVG, a legend when there are 2+ series,
and a collapsible table view with every plotted value (the tooltip never gates
a number). Colours come from CSS classes s1..s3 defined in the page, so light
and dark mode swap in one place. Marks follow the dataviz skill: bars <= 24 px,
4 px rounded data end, 2 px surface gap, 2 px lines, hairline grid, dashed
reference line with its name. Hover text sits in data-tip; the page script
inserts it with textContent.
"""

import html
import math

W, H = 760, 260
ML, MR, MT, MB = 64, 20, 18, 46


def fmt(v: float) -> str:
    """Full number under 10,000, compact above (axis style)."""
    if abs(v) >= 999_500:   # rounds to 1000K otherwise
        return f"{v / 1_000_000:.1f}M".replace(".0M", "M")
    if abs(v) >= 10_000:
        return f"{v / 1_000:.0f}K"
    return f"{v:,.0f}" if float(v).is_integer() else f"{v:,.1f}"


def full(v) -> str:
    return f"{v:,}" if isinstance(v, int) else f"{v:,.2f}"


def esc(s) -> str:
    return html.escape(str(s), quote=True)


def ticks(top: float) -> list[float]:
    raw = top / 4 or 1
    mag = 10 ** math.floor(math.log10(raw))
    step = next(m * mag for m in (1, 2, 2.5, 5, 10) if m * mag >= raw)
    return [i * step for i in range(int(top // step) + 2) if i * step <= top * 1.05 + step]


def frame(top: float, unit: str = "") -> tuple[str, float]:
    """Gridlines and y labels; returns svg and the scale top actually used."""
    ts = ticks(top)
    vmax = ts[-1]
    out = []
    for t in ts:
        y = MT + (H - MT - MB) * (1 - t / vmax)
        out.append(f'<line class="grid" x1="{ML}" x2="{W - MR}" y1="{y:.1f}" y2="{y:.1f}"/>'
                   f'<text class="tick" x="{ML - 8}" y="{y + 4:.1f}" text-anchor="end">'
                   f'{fmt(t)}{unit}</text>')
    out.append(f'<line class="axis" x1="{ML}" x2="{W - MR}" y1="{H - MB}" y2="{H - MB}"/>')
    return "".join(out), vmax


def bar_path(x: float, y: float, w: float, h: float, round_top: bool = True) -> str:
    r = min(4.0, w / 2, h) if round_top else 0
    return (f"M{x:.1f},{y + h:.1f}V{y + r:.1f}Q{x:.1f},{y:.1f} {x + r:.1f},{y:.1f}"
            f"H{x + w - r:.1f}Q{x + w:.1f},{y:.1f} {x + w:.1f},{y + r:.1f}V{y + h:.1f}Z")


def hbar_path(x: float, y: float, w: float, h: float) -> str:
    """Horizontal bar, square at the baseline (left), 4 px rounded at the data end."""
    r = min(4.0, h / 2, w)
    return (f"M{x:.1f},{y:.1f}H{x + w - r:.1f}Q{x + w:.1f},{y:.1f} {x + w:.1f},{y + r:.1f}"
            f"V{y + h - r:.1f}Q{x + w:.1f},{y + h:.1f} {x + w - r:.1f},{y + h:.1f}H{x:.1f}Z")


def legend(names: list[str], kind: str = "") -> str:
    """Legend for 2+ series; kind="line" draws line keys to mirror line marks."""
    if len(names) < 2:
        return ""
    items = "".join(f'<span><i class="key {kind} s{i + 1}"></i>{esc(n)}</span>'
                    for i, n in enumerate(names))
    return f'<div class="legend">{items}</div>'


def table_view(head: list[str], rows: list[list]) -> str:
    th = "".join(f"<th>{esc(h)}</th>" for h in head)
    tr = "".join("<tr>" + "".join(
        f"<td>{esc(full(c) if isinstance(c, (int, float)) else c)}</td>" for c in r) + "</tr>"
        for r in rows)
    return (f'<details class="tv"><summary>Show the numbers</summary>'
            f'<table><thead><tr>{th}</tr></thead><tbody>{tr}</tbody></table></details>')


def svg(body: str, label: str) -> str:
    return (f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="{esc(label)}" '
            f'preserveAspectRatio="xMidYMid meet">{body}</svg>')


def no_data(label: str) -> str:
    """Placeholder for a chart with nothing to draw (empty input), instead of a crash."""
    return f'<p class="sub">No data for: {esc(label)}</p>'


def _check_series(cats: list[str], series: list) -> None:
    short = [name for name, vals in series if len(vals) != len(cats)]
    if short:
        raise ValueError(f"series length differs from categories: {short}")


def stacked_columns(cats: list[str], series: list[tuple[str, list[int]]], label: str,
                    every: int = 1, ref: tuple[float, str] | None = None) -> str:
    """Columns (stacked when 2+ series). cats label the x axis, one in `every` shown."""
    if not cats or not series:
        return no_data(label)
    _check_series(cats, series)
    totals = [sum(s[1][i] for s in series) for i in range(len(cats))]
    grid, vmax = frame(max(totals + [ref[0] if ref else 0]))
    band = (W - ML - MR) / len(cats)
    bw = min(24.0, band * 0.72)
    ph = H - MT - MB
    out = [grid]
    for i, cat in enumerate(cats):
        x = ML + band * i + (band - bw) / 2
        base = H - MB
        present = [k for k, s in enumerate(series) if s[1][i] > 0]
        for k, (name, vals) in enumerate(series):
            h = ph * vals[i] / vmax
            if h <= 0:
                continue
            gap = 2 if k != present[0] else 0
            top = k == present[-1]
            out.append(f'<path class="s{k + 1}" d="{bar_path(x, base - h, bw, max(h - gap, 0.5), top)}"/>')
            base -= h
        tip = f"{cat}\n" + "\n".join(f"{full(s[1][i])}  {s[0]}" for s in series)
        out.append(f'<rect class="hit" x="{ML + band * i:.1f}" y="{MT}" width="{band:.1f}" '
                   f'height="{ph}" data-tip="{esc(tip)}"/>')
        if i % every == 0:
            out.append(f'<text class="tick" x="{x + bw / 2:.1f}" y="{H - MB + 16}" '
                       f'text-anchor="middle">{esc(cat)}</text>')
    if ref:
        y = MT + ph * (1 - ref[0] / vmax)
        out.append(f'<line class="ref" x1="{ML}" x2="{W - MR}" y1="{y:.1f}" y2="{y:.1f}"/>'
                   f'<text class="reflabel" x="{W - MR}" y="{y - 6:.1f}" text-anchor="end">'
                   f'{esc(ref[1])}</text>')
    rows = [[c] + [s[1][i] for s in series] for i, c in enumerate(cats)]
    return (svg("".join(out), label) + legend([s[0] for s in series])
            + table_view([""] + [s[0] for s in series], rows))


def hbars(rows: list[tuple[str, int, int]], names: list[str], label: str) -> str:
    """Horizontal bars: (row label, value, series index). Value at the bar tip."""
    if not rows:
        return no_data(label)
    rh, lw = 34, 230
    h = MT + rh * len(rows) + 8
    vmax = (max(v for _, v, _ in rows) or 1) * 1.18
    out = []
    for i, (name, v, k) in enumerate(rows):
        y = MT + rh * i
        w = (W - lw - MR) * v / vmax
        out.append(f'<text class="rowlabel" x="{lw - 10}" y="{y + 17}" text-anchor="end">'
                   f'{esc(name)}</text>'
                   f'<path class="s{k + 1}" d="{hbar_path(lw, y + 5, w, 22)}"/>'
                   f'<text class="val" x="{lw + w + 8:.1f}" y="{y + 21}">{full(v)}</text>'
                   f'<rect class="hit" x="0" y="{y}" width="{W}" height="{rh}" '
                   f'data-tip="{esc(full(v) + chr(10) + name)}"/>')
    body = (f'<svg viewBox="0 0 {W} {h}" role="img" aria-label="{esc(label)}">'
            f'<line class="axis" x1="{lw}" x2="{lw}" y1="{MT - 4}" y2="{h - 4}"/>'
            + "".join(out) + "</svg>")
    return body + legend(names) + table_view(["", "Value"], [[n, v] for n, v, _ in rows])


def lines(cats: list[str], series: list[tuple[str, list[float]]], label: str,
          unit: str = "", every: int = 1) -> str:
    if len(cats) < 2 or not series:
        return no_data(label)
    _check_series(cats, series)
    grid, vmax = frame(max(max(s[1]) for s in series), unit)
    step = (W - ML - MR) / (len(cats) - 1)
    ph = H - MT - MB
    px = lambda i: ML + step * i  # noqa: E731
    py = lambda v: MT + ph * (1 - v / vmax)  # noqa: E731
    out = [grid]
    for k, (name, vals) in enumerate(series):
        pts = " ".join(f"{px(i):.1f},{py(v):.1f}" for i, v in enumerate(vals))
        out.append(f'<polyline class="line s{k + 1}" points="{pts}"/>')
    for i, cat in enumerate(cats):
        tip = f"{cat}\n" + "\n".join(f"{s[1][i]:.1f}{unit}  {s[0]}" for s in series)
        out.append(f'<rect class="hit" x="{px(i) - step / 2:.1f}" y="{MT}" width="{step:.1f}" '
                   f'height="{ph}" data-tip="{esc(tip)}"/>')
        if i % every == 0:
            out.append(f'<text class="tick" x="{px(i):.1f}" y="{H - MB + 16}" '
                       f'text-anchor="middle">{esc(cat)}</text>')
    rows = [[c] + [round(s[1][i], 2) for s in series] for i, c in enumerate(cats)]
    return (svg("".join(out), label) + legend([s[0] for s in series], "line")
            + table_view([""] + [s[0] + (f" ({unit})" if unit else "") for s in series], rows))
