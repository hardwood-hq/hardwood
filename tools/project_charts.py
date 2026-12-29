#!/usr/bin/env python3
#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

"""Renders the project's history as self-contained HTML pages with an inline SVG chart.

    python3 tools/project_charts.py issues issues.html   issues logged vs closed (needs an authenticated gh)
    python3 tools/project_charts.py loc loc.html         lines of Java on origin/main, production vs test

Releases are read from the git tags. Needs only the Python standard library.
"""
import argparse
import json
import math
import re
import subprocess
from collections import namedtuple
from datetime import date, datetime, timedelta, timezone
from html import escape
from pathlib import Path

REPO = 'hardwood-hq/hardwood'
RELEASE_TAG = re.compile(r'v(\d+)\.(\d+)\.(\d+)\.(Alpha|Beta|CR|Final)(\d*)')

# series: two (name, values) pairs with one value per day from start;
# derived: name and JavaScript function of both values, for the tooltip and the table
Chart = namedtuple('Chart', 'title subtitle note start series derived_name derived_js derived')

WIDTH, HEIGHT, X0, X1, Y0, Y1 = 1100, 631, 56, 915, 160, 575
# Least distance between two release labels that stay readable
LABEL_DISTANCE = 15
LIGHT = '--bg:#ffffff;--ink:#191919;--ink2:#666666;--grid:#e7e7e7;--base:#c2c2c2;--s1:#257de0;--s2:#f47230'
DARK = '--bg:#191919;--ink:#efefef;--ink2:#9c9c9c;--grid:#303030;--base:#474747;--s1:#338ced;--s2:#e76624'


def run(*command):
    return subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True).stdout


def utc_day(timestamp):
    return datetime.fromisoformat(timestamp.replace('Z', '+00:00')).astimezone(timezone.utc).date()


def today():
    return datetime.now(timezone.utc).date()


def daily(start, end, value_at):
    return [value_at(start + timedelta(i)) for i in range((end - start).days + 1)]


def releases():
    """Release names by day; releases of the same day share an entry."""
    by_day = {}
    for line in run('git', 'for-each-ref', '--format=%(refname:short) %(creatordate:iso-strict)', 'refs/tags').splitlines():
        tag, created = line.split(' ', 1)
        match = RELEASE_TAG.fullmatch(tag)
        if match:
            major, minor, patch, kind, number = match.groups()
            version = f'{major}.{minor}' + (f'.{patch}' if patch != '0' else '')
            by_day.setdefault(utc_day(created), []).append(f'{version} {kind}{number}')
    if not by_day:
        raise SystemExit('No release tags found; fetch them with: git fetch --tags')
    return {day: ', '.join(sorted(names, reverse=True)) for day, names in sorted(by_day.items())}


def issues_chart():
    query = '.[] | select(.pull_request == null) | [.created_at, .closed_at // ""] | @tsv'
    rows = [line.split('\t') for line in
            run('gh', 'api', '--paginate', f'repos/{REPO}/issues?state=all&per_page=100', '--jq', query).splitlines()]
    logged = [utc_day(created) for created, _ in rows]
    closed = [utc_day(closed) for _, closed in rows if closed]
    start, end = min(logged), today()
    return Chart('Hardwood issues: logged vs closed',
                 'Cumulative GitHub issues per day',
                 'Closed covers every reason: completed, not planned and duplicate. The distance between the lines is '
                 'the number of open issues. Reopened issues count as open throughout. Pull requests are excluded.',
                 start,
                 [('logged', daily(start, end, lambda day: sum(d <= day for d in logged))),
                  ('closed', daily(start, end, lambda day: sum(d <= day for d in closed)))],
                 'open', "(a,b)=>(a-b).toLocaleString('en')", lambda a, b: f'{a - b:,}')


def java_kind(path):
    """0 for production, 1 for test, None for a file that is not counted."""
    if not path.endswith('.java') or path.startswith(('tools/', 'error-prone-checks/')):
        return None
    rooted = '/' + path
    if path.startswith(('performance-testing/', 'test-support/')) or '/src/test/' in rooted:
        return 1
    return 0 if '/src/main/' in rooted else None


def loc_chart():
    if run('git', 'rev-parse', '--is-shallow-repository').strip() == 'true':
        raise SystemExit('A shallow clone lacks the history; fetch it with: git fetch --unshallow --tags')
    log = run('git', 'log', 'origin/main', '--first-parent', '--reverse', '--no-renames', '--diff-merges=first-parent',
              '--numstat', '--format=@%cI')
    totals, by_day, day = [0, 0], {}, None
    for line in log.splitlines():
        if line.startswith('@'):
            # Rebased commits can carry an earlier date than their parent
            day = max(day or date.min, utc_day(line[1:]))
            by_day[day] = tuple(totals)
        elif line:
            added, deleted, path = line.split('\t', 2)
            kind = java_kind(path)
            if kind is not None:
                totals[kind] += int(added) - int(deleted)
                by_day[day] = tuple(totals)
    start, end, current, filled = min(by_day), max(by_day), None, []
    for i in range((end - start).days + 1):
        current = by_day.get(start + timedelta(i), current)
        filled.append(current)
    return Chart('Hardwood lines of Java: production vs test',
                 'Lines on main at the end of each day',
                 'All lines count, blank lines and comments included. Production is src/main of the shipped modules. '
                 'Test is every src/test, plus test-support and performance-testing. tools, error-prone-checks and '
                 'files other than Java are not counted.',
                 start,
                 [('production', [p for p, _ in filled]), ('test', [t for _, t in filled])],
                 'test per production line', "(a,b)=>a?(b/a).toFixed(2):'-'", lambda a, b: f'{b / a:.2f}' if a else '-')


def tick_step(top):
    magnitude = 10 ** math.floor(math.log10(top / 5))
    return next(magnitude * m for m in (1, 2, 5, 10) if top / (magnitude * m) <= 8)


def fmt_day(day):
    return f'{day.day} {day:%b %Y}'


def render_svg(chart, marks):
    n = len(chart.series[0][1]) - 1
    end = chart.start + timedelta(n)
    top = max(max(values) for _, values in chart.series)
    step = tick_step(top)
    scale = math.ceil(top * 1.02 / step) * step
    x = lambda i: X0 + (X1 - X0) * i / n
    y = lambda v: Y1 - (Y1 - Y0) * v / scale
    out = []
    for v in range(0, scale + 1, step):
        label = f'{v // 1000}K' if scale >= 10_000 and v else f'{v:,}'
        out.append(f'<line class="{"grid" if v else "base"}" x1="{X0}" x2="{X1}" y1="{y(v):.1f}" y2="{y(v):.1f}"/>'
                   f'<text class="tick" x="{X0 - 8}" y="{y(v) + 4:.1f}" text-anchor="end">{label}</text>')
    month = chart.start.replace(day=1)
    year_labelled = None
    while month <= end:
        following = (month + timedelta(32)).replace(day=1)
        left, right = x(max(0, (month - chart.start).days)), x(min(n, (following - chart.start).days))
        if month > chart.start:
            out.append(f'<line class="base" x1="{left:.1f}" x2="{left:.1f}" y1="{Y1}" y2="{Y1 + 6}"/>')
        if right - left > 28:
            out.append(f'<text class="tick" x="{(left + right) / 2:.1f}" y="{Y1 + 22}" text-anchor="middle">{month:%b}</text>')
        if month.year != year_labelled:
            out.append(f'<text class="tick" x="{(left + right) / 2:.1f}" y="{Y1 + 40}" text-anchor="middle">{month.year}</text>')
            year_labelled = month.year
        month = following
    label_at = -math.inf
    for day, name in marks.items():
        at, final = x((day - chart.start).days), ' final' if 'Final' in name else ''
        label_at = max(at + 3, label_at + LABEL_DISTANCE)
        out.append(f'<line class="rel{final}" x1="{at:.1f}" x2="{at:.1f}" y1="{Y0 - 6}" y2="{Y1}"/>'
                   f'<text class="rl{final}" transform="translate({label_at:.1f} {Y0 - 12}) rotate(-60)">{escape(name)}</text>')
    for number, (name, values) in enumerate(chart.series, 1):
        path = 'L'.join(f'{x(i):.1f} {y(v):.1f}' for i, v in enumerate(values))
        out.append(f'<path class="ln s{number}" d="M{path}"/><circle class="dot s{number}" cx="{x(n):.1f}" cy="{y(values[-1]):.1f}" r="5"/>'
                   f'<text class="end" x="{X1 + 14}" y="{y(values[-1]) + 5:.1f}">{values[-1]:,} {name}</text>')
    summary = ' and '.join(f'{values[-1]:,} {name}' for name, values in chart.series)
    svg = (f'<svg id="c" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {HEIGHT}" tabindex="0" role="img" '
           f'aria-label="{escape(chart.title)}: {summary} on {fmt_day(end)}, with releases marked"><style>{SVG_CSS}</style>{"".join(out)}'
           f'<g id="h" visibility="hidden"><line class="base" id="hl" y1="{Y0}" y2="{Y1}"/>'
           '<circle class="dot s1" id="h1" r="5"/><circle class="dot s2" id="h2" r="5"/></g></svg>')
    return svg, scale


def render_script(chart, marks, scale):
    data = dict(a=chart.series[0][1], b=chart.series[1][1], start=chart.start.isoformat(), width=WIDTH,
                x0=X0, x1=X1, y0=Y0, y1=Y1, scale=scale, rel={day.isoformat(): name for day, name in marks.items()})
    return SCRIPT.replace('@DATA@', json.dumps(data, separators=(',', ':')).replace('<', '\\u003c')).replace('@DERIVED@', chart.derived_js)


def render_page(chart, marks):
    (name1, first), (name2, second) = chart.series
    end = chart.start + timedelta(len(first) - 1)
    for day, name in marks.items():
        if not chart.start <= day <= end:
            raise SystemExit(f'{name} of {fmt_day(day)} is outside the charted {fmt_day(chart.start)} to {fmt_day(end)}; '
                             'update with: git fetch origin --tags')
    svg, scale = render_svg(chart, marks)
    rows = ''
    for day, name in [*marks.items(), (end, 'Latest data')]:
        i = (day - chart.start).days
        rows += (f'<tr><th scope="row">{escape(name)}</th><td>{fmt_day(day)}</td><td>{first[i]:,}</td><td>{second[i]:,}</td>'
                 f'<td>{chart.derived(first[i], second[i])}</td></tr>\n')
    headings = ''.join(f'<th scope="col">{escape(h.capitalize())}</th>' for h in ('release', 'date', name1, name2, chart.derived_name))
    return f'''<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{escape(chart.title)}</title>
<style>:root{{color-scheme:light dark;{LIGHT}}}@media(prefers-color-scheme:dark){{:root{{{DARK}}}}}{PAGE_CSS}</style></head>
<body><main><h1>{escape(chart.title)}</h1><p>{escape(chart.subtitle)}, {fmt_day(chart.start)} to {fmt_day(end)}. Vertical lines mark releases.</p>
<div class="scroll"><div id="w">{svg}
<div id="t" hidden><div id="td"></div><div id="tr"></div><div><i class="s1"></i><b id="v1"></b> <span>{name1}</span></div><div><i class="s2"></i><b id="v2"></b> <span>{name2}</span></div><div><i></i><b id="v3"></b> <span>{escape(chart.derived_name)}</span></div></div></div></div>
<p class="note">{escape(chart.note)}</p>
<details><summary>Counts at each release</summary><table><thead><tr>{headings}</tr></thead><tbody>
{rows}</tbody></table></details>
</main><script>{render_script(chart, marks, scale)}</script></body></html>
'''


SVG_CSS = '''text{font-size:12px;font-family:system-ui,-apple-system,"Segoe UI",sans-serif}
.grid{stroke:var(--grid)}.base,.rel{stroke:var(--base)}.rel.final{stroke:var(--ink2);stroke-width:1.5}
.tick,.rl{fill:var(--ink2)}.rl.final{fill:var(--ink);font-weight:600}.end{fill:var(--ink);font-size:14px;font-weight:600}
.ln{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}.ln.s1{stroke:var(--s1)}.ln.s2{stroke:var(--s2)}
.dot{stroke:var(--bg);stroke-width:2}.dot.s1{fill:var(--s1)}.dot.s2{fill:var(--s2)}'''

PAGE_CSS = '''
body{margin:0;padding:32px 24px;background:var(--bg);color:var(--ink);font:15px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif}
main{max-width:1100px;margin:auto}h1{font-size:22px;margin:0}p{margin:4px 0 16px;color:var(--ink2)}.note{margin-top:12px}
.scroll{overflow-x:auto}#w{position:relative;min-width:760px}svg{display:block;width:100%;height:auto}
#t{position:absolute;pointer-events:none;background:var(--bg);border:1px solid var(--base);border-radius:6px;padding:8px 12px;font-size:13px;white-space:nowrap}
#t span{color:var(--ink2)}#t i{display:inline-block;width:14px;height:2px;vertical-align:middle;margin-right:8px}
i.s1{background:var(--s1)}i.s2{background:var(--s2)}
details{margin-top:16px}summary{cursor:pointer}table{border-collapse:collapse;margin-top:8px;font-variant-numeric:tabular-nums}
th,td{text-align:right;padding:4px 16px 4px 0;border-bottom:1px solid var(--grid);font-weight:400}thead th{color:var(--ink2)}th:first-child{text-align:left}'''

SCRIPT = '''const D=@DATA@,derived=@DERIVED@;
const $=id=>document.getElementById(id),svg=$('c'),tip=$('t'),n=D.a.length-1;let cur=n;
const X=i=>D.x0+(D.x1-D.x0)*i/n,Y=v=>D.y1-(D.y1-D.y0)*v/D.scale;
function show(i){
  cur=i=Math.max(0,Math.min(n,i));const x=X(i),a=D.a[i],b=D.b[i];
  $('hl').setAttribute('x1',x);$('hl').setAttribute('x2',x);
  for(const [id,v] of [['h1',a],['h2',b]]){$(id).setAttribute('cx',x);$(id).setAttribute('cy',Y(v));}
  $('h').setAttribute('visibility','visible');
  const day=new Date(Date.parse(D.start)+i*864e5),release=D.rel[day.toISOString().slice(0,10)];
  $('td').textContent=day.toLocaleDateString('en-GB',{day:'numeric',month:'short',year:'numeric',timeZone:'UTC'});
  $('tr').textContent=release?'Release: '+release:'';
  $('v1').textContent=a.toLocaleString('en');$('v2').textContent=b.toLocaleString('en');$('v3').textContent=derived(a,b);
  tip.hidden=false;const k=svg.getBoundingClientRect().width/D.width,px=x*k,w=tip.offsetWidth;
  tip.style.left=(px>w+24?px-w-12:px+12)+'px';tip.style.top=(D.y0+8)*k+'px';
}
function hide(){$('h').setAttribute('visibility','hidden');tip.hidden=true;}
svg.addEventListener('pointermove',e=>{const r=svg.getBoundingClientRect(),x=(e.clientX-r.left)*D.width/r.width;show(Math.round((x-D.x0)/(D.x1-D.x0)*n));});
svg.addEventListener('pointerleave',hide);
svg.addEventListener('focus',()=>{if(svg.matches(':focus-visible'))show(cur);});
svg.addEventListener('blur',hide);
svg.addEventListener('keydown',e=>{const s={ArrowLeft:-1,ArrowRight:1,PageUp:-7,PageDown:7}[e.key];if(s){e.preventDefault();show(cur+s);}});'''


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('chart', choices=('issues', 'loc'))
    parser.add_argument('output', type=Path, help='the HTML file to write')
    args = parser.parse_args()
    chart = {'issues': issues_chart, 'loc': loc_chart}[args.chart]()
    args.output.write_text(render_page(chart, releases()), encoding='utf-8')


if __name__ == '__main__':
    main()
