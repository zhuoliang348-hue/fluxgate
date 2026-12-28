"""Render Go pprof CPU stacks as a portable SVG without a graph server."""
from dataclasses import dataclass, field
from html import escape
from pathlib import Path
import re
import subprocess
import sys
import zlib


@dataclass
class Node:
    ms: int = 0
    children: dict = field(default_factory=dict)


def stacks(profile):
    text = subprocess.check_output(
        ["go", "tool", "pprof", "-traces", "-unit=ms", profile], encoding="utf-8"
    )
    parts = re.split(r"^-+\+-+\s*$", text, flags=re.M)
    total = int(re.search(r"Total samples = (\d+)ms", parts[0])[1])
    root = Node()
    for part in parts[1:]:
        if not part.strip():
            continue
        block = re.search(r"^\s*(\d+)ms\s+(.+)", part, re.M | re.S)
        if block is None:
            raise ValueError(part)
        weight = int(block[1])
        node = root
        node.ms += weight
        for frame in reversed(block[2].strip().splitlines()):
            node = node.children.setdefault(frame.strip(), Node())
            node.ms += weight
    if root.ms != total:
        raise ValueError(f"pprof total {total} ms, parsed {root.ms} ms")
    return root


def render(profile):
    root = stacks(profile)
    rows = []

    def walk(node, name, start, depth):
        width = 1540 * node.ms / root.ms
        if width < 2:
            return
        rows.append((depth, 30 + 1540 * start / root.ms, width, name, node.ms))
        for key, child in sorted(node.children.items()):
            walk(child, key, start, depth + 1)
            start += child.ms

    walk(root, "all stacks", 0, 0)
    bottom = max(x[0] for x in rows) * 20 + 92
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1600 {bottom+50}" width="1600" height="{bottom+50}">',
        '<style>text{font:12px monospace;fill:#162031}g:hover rect{fill:#83e7d5}</style>',
        '<rect width="100%" height="100%" fill="#f8fafc"/>',
        f'<text x="30" y="35" style="font:bold 24px sans-serif">FluxGate / {escape(profile.stem)} · CPU</text>',
        f'<text x="30" y="61">JSON + SSE  |  {root.ms:,} ms sampled  |  Width = share of CPU samples  |  Read bottom up  |  Hover for full names</text>',
    ]
    for level, x, w, name, ms in rows:
        y = bottom - 20 * level
        short = name.replace("github.com/fluxgate/fluxgate/internal/", "")
        color = 20 + zlib.crc32(name.encode()) % 27
        fill = f"hsl({color},90%,72%)" if level else "#cbd5e1"
        tooltip = escape(f"{name} | {ms} ms ({100*ms/root.ms:.2f}%)")
        out.append(f'<g><title>{tooltip}</title><rect x="{x:.2f}" y="{y}" width="{w-.6:.2f}" height="19" rx="1" fill="{fill}"/>')
        limit = int((w - 10) / 7.5)
        if limit >= 4:
            label = short if len(short) <= limit else "…" + short[1-limit:]
            out.append(f'<text x="{x+4:.2f}" y="{y+14}">{escape(label)}</text>')
        out.append("</g>")
    out.append("</svg>")
    dest = Path("docs/flames") / (profile.stem.lower() + ".svg")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text("\n".join(out) + "\n", encoding="utf-8")
    print(f"{dest}  {root.ms} ms  {len(rows)} frames")


if __name__ == "__main__":
    for filename in sys.argv[1:]:
        render(Path(filename))
