#!/usr/bin/env python3
"""Who does each step of the debug flow (DATA-FAULT-RUNBOOK.md §3): one column per role, as §2 names them, the
steps going down in order. Writes debug-flow-roles.svg beside this file; edit this, not the SVG. Run by
render.sh."""
import html
import pathlib

LANES = [
    ("privacy", "Privacy official", ""),
    ("operator", "Operator", "pipeline.view,\npipeline.operate"),
    ("debugger", "Debugger", "data.shape, debug.request,\nphi.debug; buyer's, or the\nvendor's under a BAA"),
    ("approver", "Approver", "debug.approve; the security\nofficial and delegates"),
    ("keys", "Key administrator", "keys.admin"),
    ("author", "Set author", "no API access; the vendor\n(standards sets) or the buyer's\ndelivery team (kit sets)"),
    ("reviewer", "Set reviewer", "holds the set-signing key"),
    ("verifier", "Verifier", "data.shape; never the\ndebugger or fix checker"),
    ("producer", "Producer", "the sender"),
]
# Fill by the most a step may see, as in debug-flow-overview.
NONE, T0, T2, SIGNED, INCIDENT = "#eef1f5", "#dcefdc", "#fbd5b5", "#d6e4f5", "#f5d6d6"
# id: (lane, row, text, fill)
STEPS = {
    "signoff": ("privacy", 1, "Sign-off for tier 0x,\nif the vendor helps (§2.1)", NONE),
    "kept": ("operator", 0, "Read what is kept\n(§10.2)", NONE),
    "incident": ("privacy", 2, "If PHI went astray:\nincident? breach? (§12.1)", INCIDENT),
    "tier0": ("debugger", 1, "Tier 0: shape,\ncoverage (§10.3)", T0),
    "kind": ("debugger", 2, "Decide the kind\n(§10.4)", NONE),
    "limit": ("operator", 3, "Raise the limit\n(§10.4)", NONE),
    "copy": ("author", 3, "Synthetic copy: quick-\nrun, kit check (§10.5)", NONE),
    "resend": ("producer", 3, "Fix the data, resend\n(§9's table)", NONE),
    "case": ("debugger", 4, "Open a debug case\n(§10.6)", NONE),
    "approve": ("approver", 5, "Approve the case\n(§10.6)", NONE),
    "key": ("keys", 6, "Register the reader's\nsealing key (§10.6)", NONE),
    "grant": ("approver", 7, "Approve each grant,\nfewest hours (§10.7)", NONE),
    "read": ("debugger", 8, "Lineage, replay\nunder the grant (§10.7)", T2),
    "fix": ("author", 9, "Write the fix, add\na regression case (§10.8)", NONE),
    "check": ("debugger", 10, "Fix check: replay\nwith the fix (§10.9)", T2),
    "sign": ("reviewer", 11, "Review and sign\nthe set (§10.10)", SIGNED),
    "pre": ("verifier", 12, "Coverage with the signed\nset (§15 step 3)", T0),
    "deploy": ("operator", 13, "Deploy under change\ncontrol (§10.10)", SIGNED),
    "apply": ("operator", 14, "Retry, reprocess\n(§10.11)", NONE),
    "post": ("verifier", 15, "Verify after deploying\n(§10.13, §15 step 4)", T0),
    "delete": ("debugger", 16, "Delete every copy\nread (§10.12)", NONE),
    "attest": ("approver", 17, "Revoke, attest\n(§10.12)", NONE),
    "close": ("approver", 18, "Close the case on the\nverifier's word (§10.14)", NONE),
}
# (from, to, label, style): style "", "dashed" (only if), "dotted" (a prerequisite)
EDGES = [
    ("kept", "tier0", "", ""), ("kept", "incident", "", "dashed"),
    ("signoff", "tier0", "", "dotted"), ("tier0", "kind", "", ""),
    ("kind", "limit", "a limit", ""), ("kind", "copy", "the set", ""), ("kind", "resend", "the data", ""),
    ("copy", "case", "values needed", ""), ("copy", "fix", "reproduced", ""),
    ("case", "approve", "", ""), ("approve", "key", "", ""), ("key", "grant", "", ""), ("grant", "read", "", ""),
    ("read", "fix", "", ""), ("fix", "check", "", ""), ("grant", "check", "fix-check\ngrant", "dotted"),
    ("check", "sign", "", ""), ("sign", "pre", "", ""), ("pre", "deploy", "", ""),
    ("deploy", "apply", "", ""), ("apply", "post", "", ""), ("limit", "apply", "", "dashed"),
    ("resend", "post", "after the\nresend", "dashed"),
    ("post", "delete", "it works", ""), ("delete", "attest", "", ""), ("attest", "close", "", ""),
]
# Pairs that must be different people.
APART = [("case", "approve", "not the opener"), ("fix", "sign", "not the author"),
         ("check", "post", "not the diagnoser")]

LANE_W, BOX_W, BOX_H, ROW, TOP, LEFT = 150, 134, 38, 66, 120, 20
GAP = (ROW - BOX_H) / 2
lane_x = {key: LEFT + i * LANE_W for i, (key, _, _) in enumerate(LANES)}
rows = max(r for _, r, _, _ in STEPS.values()) + 1
WIDTH = LEFT * 2 + LANE_W * len(LANES)
HEIGHT = TOP + rows * ROW + 120


def box(step):
    lane, row, _, _ = STEPS[step]
    x = lane_x[lane] + (LANE_W - BOX_W) / 2
    y = TOP + row * ROW + GAP
    return x, y, x + BOX_W, y + BOX_H


def text(x, y, lines, size=10, weight="normal", anchor="middle", colour="#222222"):
    out = []
    for i, line in enumerate(lines):
        out.append(f'<text x="{x:.1f}" y="{y + i * (size + 2):.1f}" font-size="{size}" font-weight="{weight}" '
                   f'text-anchor="{anchor}" fill="{colour}">{html.escape(line)}</text>')
    return out


def occupied(lane, first, last):
    """Whether a step of the lane sits in a row strictly between first and last."""
    return any(l == lane and first < r < last for l, r, _, _ in STEPS.values())


def route(a, b):
    """An elbow path from a's bottom to b's top, kept off the boxes between; and a point for its label."""
    la, ra, _, _ = STEPS[a]
    lb, rb, _, _ = STEPS[b]
    ax0, ay0, ax1, ay1 = box(a)
    bx0, by0, bx1, by1 = box(b)
    xa, xb = (ax0 + ax1) / 2, (bx0 + bx1) / 2
    if ra == rb:  # the same row: straight across, side to side
        y = (ay0 + ay1) / 2
        return [(ax1, y), (bx0, y)] if bx0 > ax0 else [(ax0, y), (bx1, y)], ((ax1 + bx0) / 2 - 20, y - 4)
    if la == lb:
        if not occupied(la, ra, rb):
            return [(xa, ay1), (xb, by0)], (xa + 4, (ay1 + by0) / 2)
        side = ax0 - 4  # around the boxes between, along the lane's left edge
        return [(xa - 30, ay1), (xa - 30, ay1 + GAP), (side, ay1 + GAP), (side, by0 - GAP), (xb - 30, by0 - GAP),
                (xb - 30, by0)], (side + 4, (ay1 + by0) / 2)
    if not occupied(la, ra, rb):  # down the source's lane, across just above the target
        y = by0 - GAP
        at = (xa + 4, (ay1 + y) / 2) if rb - ra > 1 else (xb + (4 if xb > xa else -60), y - 3)
        return [(xa, ay1), (xa, y), (xb, y), (xb, by0)], at
    if not occupied(lb, ra, rb):  # across just below the source, down the target's lane
        y = ay1 + GAP
        at = (xb + 4, (y + by0) / 2) if rb - ra > 1 else (xb + (4 if xb > xa else -60), y - 3)
        return [(xa, ay1), (xa, y), (xb, y), (xb, by0)], at
    side = bx0 - 6
    return [(xa, ay1), (xa, ay1 + GAP), (side, ay1 + GAP), (side, by0 - GAP), (xb, by0 - GAP), (xb, by0)], \
        (side + 4, (ay1 + by0) / 2)


svg = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{HEIGHT}" viewBox="0 0 {WIDTH} {HEIGHT}" '
       f'font-family="Helvetica, Arial, sans-serif">',
       '<defs><marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" '
       'orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#555555"/></marker></defs>',
       f'<rect width="{WIDTH}" height="{HEIGHT}" fill="#ffffff"/>']
svg += text(LEFT, 22, ["Who does each step of the debug flow. Steps go down in order; each names the runbook section "
                       "that explains it."], 12, "bold", "start")
svg += text(LEFT, 38, ["A red dashed line joins two steps that must be done by different people. Colours: the most "
                       "a step may see (as in the overview)."], 10, anchor="start", colour="#444444")
for i, (key, name, rights) in enumerate(LANES):
    x = lane_x[key]
    svg.append(f'<rect x="{x}" y="50" width="{LANE_W}" height="{HEIGHT - 50 - 100}" '
               f'fill="{"#f7f7f7" if i % 2 == 0 else "#ffffff"}" stroke="#d0d0d0"/>')
    svg += text(x + LANE_W / 2, 66, [name], 11, "bold")
    svg += text(x + LANE_W / 2, 80, rights.split("\n"), 8.5, colour="#555555")
for a, b, label, style in EDGES:
    points, at = route(a, b)
    dash = {"dashed": ' stroke-dasharray="5,3"', "dotted": ' stroke-dasharray="1.5,3"'}.get(style, "")
    path = "M" + " L".join(f"{x:.1f},{y:.1f}" for x, y in points)
    svg.append(f'<path d="{path}" fill="none" stroke="#555555" stroke-width="1.1"{dash} marker-end="url(#arrow)"/>')
    if label:
        svg += text(at[0], at[1], label.split("\n"), 8.5, anchor="start", colour="#333333")
for a, b, label in APART:
    ax0, ay0, ax1, ay1 = box(a)
    bx0, by0, bx1, by1 = box(b)
    xa, ya = (ax1 if bx0 > ax0 else ax0), (ay0 + ay1) / 2
    xb, yb = (bx0 if bx0 > ax0 else bx1), (by0 + by1) / 2
    svg.append(f'<path d="M{xa:.1f},{ya:.1f} C{xa + 30:.1f},{ya:.1f} {xb - 30:.1f},{yb:.1f} {xb:.1f},{yb:.1f}" '
               f'fill="none" stroke="#c0392b" stroke-width="1.2" stroke-dasharray="4,3"/>')
    mx, my = (xa + xb) / 2, (ya + yb) / 2
    svg.append(f'<rect x="{mx - 42:.1f}" y="{my - 8:.1f}" width="84" height="13" rx="3" fill="#ffffff" '
               f'stroke="#c0392b" stroke-width="0.6"/>')
    svg += text(mx, my + 2, [label], 8.5, colour="#c0392b")
for step, (lane, row, label, fill) in STEPS.items():
    x0, y0, x1, y1 = box(step)
    svg.append(f'<rect x="{x0:.1f}" y="{y0:.1f}" width="{BOX_W}" height="{BOX_H}" rx="7" fill="{fill}" '
               f'stroke="#555555"/>')
    lines = label.split("\n")
    svg += text((x0 + x1) / 2, y0 + BOX_H / 2 - (len(lines) - 1) * 6 + 3.5, lines, 10)
legend_y = TOP + rows * ROW + 30
items = [(NONE, "IDs, codes, counts; synthetic data"), (T0, "Tier 0: masked, sealed, audited"),
         (T2, "Tier 1 or 2: under a grant"), (SIGNED, "A signed set: integrity"), (INCIDENT, "Incident response")]
for i, (fill, label) in enumerate(items):
    x = LEFT + i * 255
    svg.append(f'<rect x="{x}" y="{legend_y}" width="18" height="12" fill="{fill}" stroke="#555555"/>')
    svg += text(x + 24, legend_y + 10, [label], 10, anchor="start")
y2 = legend_y + 30
for i, (dash, label) in enumerate([("", "the flow"), ("5,3", "only if"), ("1.5,3", "needed first")]):
    x = LEFT + i * 255
    extra = f' stroke-dasharray="{dash}"' if dash else ""
    svg.append(f'<path d="M{x},{y2} L{x + 30},{y2}" stroke="#555555" stroke-width="1.1"{extra} '
               f'marker-end="url(#arrow)"/>')
    svg += text(x + 38, y2 + 4, [label], 10, anchor="start")
svg.append("</svg>")
pathlib.Path(__file__).with_suffix(".svg").write_text("\n".join(svg) + "\n", encoding="utf-8")
