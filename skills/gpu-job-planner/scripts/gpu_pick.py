#!/usr/bin/env python3
"""Rank candidate GPU placements for a job, from live cluster state.

Reads availability from a running gpu-cluster-dashboard API when there is one
(it already knows every node, every card, free VRAM, utilisation and who is on
it), and falls back to ssh + nvidia-smi when there is not.

Exit codes are the point of this script:
    0  candidate placements were found and printed (#1 is the recommendation)
    2  the cluster was readable, but nothing fits the request
    3  availability could not be determined at all

2 and 3 mean STOP. They must never be treated as "probably fine, go ahead" --
a job placed on a guess either fails later or lands on someone else's card.

Examples
--------
    # single card, need 20 GB
    python gpu_pick.py --need-gb 20

    # 4 cards on one node for DDP, 30 GB each
    python gpu_pick.py --need-gb 30 --gpus 4

    # no dashboard running: read the nodes directly
    python gpu_pick.py --need-gb 20 --ssh node1,node2,node3

    # estimate the need instead of hand-computing it
    python gpu_pick.py --params 7B --task lora
"""

import argparse
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request

# Both transports are configurable, so this works on a cluster it was not
# written for: point GPU_DASHBOARD_API at a dashboard, and/or list the nodes in
# GPU_NODES or ~/.config/gpu-job-planner/nodes for the plain-ssh path.
DEFAULT_API = os.environ.get("GPU_DASHBOARD_API", "http://localhost:8722/api/cluster")
NODES_ENV = "GPU_NODES"
NODES_FILE = os.path.expanduser("~/.config/gpu-job-planner/nodes")

# Never plan to consume every last byte of a shared card. The other tenants'
# allocators grow on demand (PyTorch's caching allocator especially), so a card
# that looks like it has 3 GB spare today can need it tomorrow -- and the OOM
# lands on THEM, hours into their run, not on you.
DEFAULT_RESERVE_GB = 4.0

# Rough relative training-throughput classes; higher is faster silicon. Only
# the ORDER matters, so precision is beside the point -- what matters is that
# an A100 holding a quiet co-tenant outranks a completely empty V100, because
# the same job finishes 2-3x sooner on it. First matching substring wins.
PERF = (
    ("B200", 10), ("B100", 10),
    ("H200", 9), ("H100", 9), ("H800", 9),
    ("A100", 7), ("A800", 7),
    ("L40", 6), ("4090", 6),
    ("A40", 5), ("A30", 5), ("A6000", 5), ("3090", 5),
    ("V100", 4),
    ("T4", 2), ("P100", 2),
)


def perf_class(model):
    m = (model or "").upper().replace(" ", "")
    for pat, cls in PERF:
        if pat in m:
            return cls
    return 3  # unknown silicon: below V100, above the truly old cards


# GB per billion parameters, by job type. Deliberately the loose arithmetic
# from references/sizing.md (1e9 params x 1 byte == 1 GB): the 75%-of-budget
# rule and a measured step correct the number later, so more digits here
# would be false precision. Margins cover batch=1 activations / adapters /
# KV cache respectively.
ESTIMATE_GB_PER_B = {
    "full":  16 * 1.15,
    "lora":  2 * 1.2,
    "qlora": 0.7,
    "infer": 2 * 1.2,
}


def parse_params(text):
    """'7B' -> 7.0, '700M' -> 0.7. The suffix is mandatory: a bare number
    would silently mean different things to different people."""
    m = re.fullmatch(r"\s*(\d*\.?\d+)\s*([MmBb])\s*", text or "")
    if not m:
        raise ValueError("--params needs a number with an M or B suffix, "
                         "e.g. 700M or 7B")
    return float(m.group(1)) / (1.0 if m.group(2) in "Bb" else 1e3)


def estimate_need_gb(params_b, task):
    return params_b * ESTIMATE_GB_PER_B[task]


class Unavailable(Exception):
    """Cluster state could not be determined. Never guess past this."""


def known_nodes(flag):
    """Nodes for the ssh path: --ssh flag first, then $GPU_NODES, then the file."""
    raw = flag or os.environ.get(NODES_ENV, "")
    if not raw and os.path.isfile(NODES_FILE):
        with open(NODES_FILE) as f:
            raw = ",".join(l.strip() for l in f if l.strip() and not l.startswith("#"))
    return [n.strip() for n in raw.split(",") if n.strip()]


# --------------------------------------------------------------------- input --
def from_dashboard(api, timeout=6):
    """Read state from the dashboard API. Returns a list of card dicts."""
    try:
        with urllib.request.urlopen(api, timeout=timeout) as r:
            data = json.loads(r.read().decode("utf-8"))
    except (urllib.error.URLError, OSError, ValueError) as e:
        raise Unavailable(f"dashboard API unreachable at {api}: {e}")

    if data.get("demo"):
        raise Unavailable(
            "the dashboard is running with --demo, so its data is fake. "
            "Restart it against the real cluster before planning a job."
        )

    cards = []
    for meta in data.get("nodeList") or []:
        node = meta["name"]
        nd = (data.get("nodes") or {}).get(node) or {}
        if not nd.get("online"):
            continue
        for g in nd.get("gpus") or []:
            total, used, util = (g.get(k) for k in ("memTotal", "memUsed", "util"))
            if not all(type(v) in (int, float) for v in (total, used, util)):
                continue
            if not (total > 0 and 0 <= used <= total and 0 <= util <= 100):
                continue
            cards.append({
                "node": node,
                "index": g.get("index"),
                "model": nd.get("gpuModel") or meta.get("gpuModel") or "",
                "free_mb": max(0, total - used),
                "total_mb": total,
                "util": util,
                "occupants": [u.get("user") for u in (g.get("users") or [])],
                "stalled": bool(g.get("stalled")),
            })
    if not cards:
        raise Unavailable(
            "the dashboard is up but reports no online node with GPUs. "
            "Check the route badge and the per-node offline reason."
        )
    return cards, (data.get("me") or "")


def from_ssh(nodes, timeout=40):
    """Fall back to ssh + nvidia-smi. No occupant info is available this way."""
    query = ("nvidia-smi --query-gpu=index,name,utilization.gpu,memory.used,memory.total "
             "--format=csv,noheader,nounits")
    cards, errors = [], []
    for node in nodes:
        try:
            out = subprocess.run(
                ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15", node, query],
                capture_output=True, text=True, timeout=timeout,
            )
        except (subprocess.TimeoutExpired, OSError) as e:
            errors.append(f"{node}: {e}")
            continue
        if out.returncode != 0:
            errors.append(f"{node}: ssh exit {out.returncode}: {out.stderr.strip()[:120]}")
            continue
        for line in out.stdout.splitlines():
            parts = [p.strip() for p in line.split(",")]
            if len(parts) < 5:
                continue
            try:
                idx, util, used, total = (int(parts[0]), int(parts[2]),
                                          int(parts[3]), int(parts[4]))
            except ValueError:
                continue
            cards.append({
                "node": node, "index": idx, "model": parts[1],
                "free_mb": max(0, total - used), "total_mb": total, "util": util,
                "occupants": None,  # unknown over this path
                "stalled": False,
            })
    if not cards:
        raise Unavailable("no node answered nvidia-smi over ssh. " + "; ".join(errors))
    return cards, ""


# ------------------------------------------------------------------ ranking --
def usable(card, need_mb, reserve_mb, max_util):
    return (card["free_mb"] - reserve_mb) >= need_mb and card["util"] < max_util


def rank_key(card):
    """Best first: faster silicon, then empty, then quiet, then roomy.

    Silicon class deliberately dominates emptiness: an A100 sharing with a
    quiet tenant trains a typical job 2-3x faster than an empty V100, and
    time-slicing against a near-idle co-tenant costs far less than that.

    Utilisation is bucketed rather than compared exactly: it is an instantaneous
    sample, so treating 31% as meaningfully worse than 29% is false precision.
    """
    empty = 0 if not card["occupants"] else 1
    util_bucket = card["util"] // 20
    return (-perf_class(card["model"]), empty, util_bucket, -card["free_mb"])


def pick(cards, need_mb, count, reserve_mb, max_util, top=1):
    """Rank candidate placements, best first; return up to `top` of them.

    Each placement is a list of `count` cards on one node, devices in
    ascending physical order. #1 is always the placement the old
    single-answer picker chose -- the ranking rules are unchanged, only the
    display cut-off moved. Returns (placements, usable_cards).
    """
    ok = [c for c in cards if usable(c, need_mb, reserve_mb, max_util)]
    if count == 1:
        ranked = sorted(ok, key=rank_key)
        return [[c] for c in ranked[:top]], ok

    by_node = {}
    for c in ok:
        by_node.setdefault(c["node"], []).append(c)
    groups = []
    for group in by_node.values():
        if len(group) < count:
            continue
        chosen = sorted(group, key=rank_key)[:count]
        # score a node by its worst card: a DDP group runs at the speed of its
        # slowest rank, and OOMs on its tightest card
        score = (-min(perf_class(c["model"]) for c in chosen),
                 min(0 if not c["occupants"] else 1 for c in chosen),
                 max(c["util"] for c in chosen),
                 -min(c["free_mb"] for c in chosen))
        groups.append((score, chosen))
    groups.sort(key=lambda g: g[0])
    # Emit devices in ascending physical order. CUDA_VISIBLE_DEVICES order maps
    # logical ranks onto physical cards, so a scrambled list makes rank 0 land
    # on an arbitrary GPU -- confusing in logs, and on NVLink/NVSwitch machines
    # it can pair neighbouring ranks across a slower link.
    return [sorted(g[1], key=lambda c: c["index"]) for g in groups[:top]], ok


# ------------------------------------------------------------------- output --
def describe(card, me):
    who = card["occupants"]
    if who is None:
        tag = "occupants unknown (ssh fallback)"
    elif not who:
        tag = "empty"
    else:
        names = ["%s%s" % (u, " <-YOU" if me and u == me else "") for u in who]
        tag = "shared with " + ", ".join(names)
    stall = "  [co-tenant looks stalled]" if card["stalled"] else ""
    return "  %s GPU%-2s %-12s free %6.1f GB / %.0f GB   util %3d%%   %s%s" % (
        card["node"], card["index"], card["model"],
        card["free_mb"] / 1024, card["total_mb"] / 1024, card["util"], tag, stall)


def main():
    ap = argparse.ArgumentParser(description="Rank candidate GPU placements for a job from live cluster state.")
    ap.add_argument("--need-gb", type=float, default=None,
                    help="VRAM this job needs PER PROCESS, in GB")
    ap.add_argument("--params", default=None,
                    help="model size, e.g. 700M or 7B -- estimates --need-gb "
                         "for you (requires --task)")
    ap.add_argument("--task", choices=sorted(ESTIMATE_GB_PER_B),
                    help="job type for the --params estimate")
    ap.add_argument("--gpus", type=int, default=1, help="how many cards (default 1)")
    ap.add_argument("--reserve-gb", type=float, default=DEFAULT_RESERVE_GB,
                    help="headroom left for existing tenants (default %.0f)" % DEFAULT_RESERVE_GB)
    ap.add_argument("--max-util", type=int, default=60,
                    help="skip cards already busier than this %% (default 60)")
    ap.add_argument("--api", default=DEFAULT_API,
                    help="dashboard API URL (or set $GPU_DASHBOARD_API)")
    ap.add_argument("--ssh", default="",
                    help="comma-separated nodes for the ssh fallback "
                         "(or set $%s, or write %s)" % (NODES_ENV, NODES_FILE))
    ap.add_argument("--json", action="store_true", help="emit machine-readable JSON")
    ap.add_argument("--top", type=int, default=5,
                    help="how many candidate placements to list (default 5)")
    args = ap.parse_args()

    if (args.need_gb is None) == (args.params is None):
        ap.error("give exactly one of --need-gb or --params")
    if args.task and args.params is None:
        ap.error("--task only makes sense together with --params")
    if args.params is not None and not args.task:
        ap.error("--params requires --task (%s)" % ", ".join(sorted(ESTIMATE_GB_PER_B)))
    if args.top < 1:
        ap.error("--top must be at least 1")
    if args.gpus < 1:
        ap.error("--gpus must be at least 1")

    estimate = None
    if args.params is not None:
        try:
            params_b = parse_params(args.params)
        except ValueError as e:
            ap.error(str(e))
        need_gb = estimate_need_gb(params_b, args.task)
        estimate = {"params_b": params_b, "task": args.task,
                    "need_gb": round(need_gb, 1),
                    "formula": "%.3g B-params x %.3g GB/B (%s)"
                               % (params_b, ESTIMATE_GB_PER_B[args.task], args.task)}
    else:
        need_gb = args.need_gb

    if need_gb <= 0:
        ap.error("--need-gb (or the --params estimate) must be positive")

    need_mb = int(need_gb * 1024)
    reserve_mb = int(args.reserve_gb * 1024)

    try:
        try:
            cards, me = from_dashboard(args.api)
            source = "dashboard %s" % args.api
        except Unavailable as first:
            nodes = known_nodes(args.ssh)
            if not nodes:
                raise Unavailable(
                    "%s\nNo nodes known for the ssh fallback either. Pass --ssh "
                    "node1,node2,..., set $%s, or list one node per line in %s."
                    % (first, NODES_ENV, NODES_FILE))
            cards, me = from_ssh(nodes)
            source = "ssh + nvidia-smi"
    except Unavailable as e:
        print("CANNOT DETERMINE GPU AVAILABILITY\n  %s" % e, file=sys.stderr)
        print("\nSTOP. Do not launch anything and do not report results you have not "
              "produced. Tell the user the job is blocked and why.", file=sys.stderr)
        return 3

    placements, candidates = pick(cards, need_mb, args.gpus, reserve_mb,
                                  args.max_util, args.top)

    if args.json:
        print(json.dumps({
            "source": source, "me": me,
            "request": {"need_gb": round(need_gb, 1) if estimate else args.need_gb, "gpus": args.gpus,
                        "reserve_gb": args.reserve_gb, "max_util": args.max_util,
                        "top": args.top},
            "estimate": estimate,
            "chosen": placements[0] if placements else None,
            "top": [{"cards": p,
                     "budget_gb": round(min(c["free_mb"] for c in p) / 1024.0
                                        - args.reserve_gb, 1)}
                    for p in placements],
            "candidates": candidates, "all": cards,
        }, indent=2))
        return 0 if placements else 2

    print("source: %s   (%d cards seen)" % (source, len(cards)))
    if estimate:
        print("estimate: %s %s ~= %.1f GB per process   (%s)"
              % (args.params.strip(), args.task, need_gb, estimate["formula"]))
        print("          confirm with torch.cuda.max_memory_allocated() "
              "after a few steps")

    if not placements:
        print("\nNO PLACEMENT FOUND for %d x %.1f GB (+%.1f GB reserved, util < %d%%)"
              % (args.gpus, need_gb, args.reserve_gb, args.max_util))
        print("\nBest cards currently available:")
        for c in sorted(cards, key=rank_key)[:6]:
            print(describe(c, me))
        print("\nSTOP. Either wait, ask for a smaller footprint, or reduce --gpus.")
        print("Do not fall back to 'just use GPU 0' -- that is how you land on a "
              "card someone is already saturating.")
        return 2

    # The script ranks; the user disposes. Reserved capacity ("the A100s are
    # promised to someone tonight") is a social convention no cluster state can
    # show, so every viable option is listed rather than only the winner.
    best_class = min(perf_class(c["model"]) for c in placements[0])
    print("\nCANDIDATES   (need %.1f GB per process, +%.1f GB reserved, util < %d%%)"
          % (need_gb, args.reserve_gb, args.max_util))
    for i, p in enumerate(placements, 1):
        budget = min(c["free_mb"] for c in p) / 1024.0 - args.reserve_gb
        print("\n  #%d%s" % (i, "  RECOMMENDED" if i == 1 else ""))
        for c in p:
            print("  " + describe(c, me))
        notes = ["budget %.1f GB (%.1fx the need)" % (budget, budget / need_gb)]
        notes.append("room to raise batch/seq toward 75%" if budget / need_gb >= 2
                     else "size to ~75% of it")
        if min(perf_class(c["model"]) for c in p) < best_class:
            notes.append("slower silicon class than #1")
        print("     " + "; ".join(notes))

    first = placements[0]
    node = first[0]["node"]
    devs = ",".join(str(c["index"]) for c in first)
    print("\n  launch template -- candidate #1; swap node and devices if the "
          "user picks another:")
    if args.gpus > 1:
        print("  ssh %s 'cd <workdir> && CUDA_VISIBLE_DEVICES=%s nohup torchrun "
              "--standalone --nproc_per_node %d train.py ... > train.log 2>&1 &'"
              % (node, devs, args.gpus))
    else:
        print("  ssh %s 'cd <workdir> && CUDA_VISIBLE_DEVICES=%s nohup python "
              "train.py ... > train.log 2>&1 &'" % (node, devs))
    print("\nAfter launching, verify it is actually using the card:")
    print("  python gpu_verify.py --node %s --gpus %s" % (node, devs))
    return 0


if __name__ == "__main__":
    sys.exit(main())
