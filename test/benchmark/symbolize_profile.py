#!/usr/bin/env python3
"""Turns a SamplingProfiler dump (sampling_profiler.hpp) into a report.

    symbolize_profile.py <binary> <profile.txt> [--section SUBSTR] [--top N]
                         [--callers FUNC_SUBSTR] [--lines FUNC_SUBSTR]

For each section: the functions by self time and by inclusive time (a function
counts once per sample however often it recurs). Inlined frames are expanded,
so time inside an inlined helper is attributed to the helper.

  --callers S   for functions whose name contains S: who calls them, by samples
  --lines S     for functions whose name contains S: self time by source line
"""
import argparse
import collections
import re
import subprocess
import sys


def symbolize(binary, addresses):
    """address -> list of (function, file:line), innermost first."""
    out = {}
    addresses = sorted(addresses)
    if not addresses:
        return out
    proc = subprocess.run(
        ["addr2line", "-f", "-i", "-C", "-a", "-e", binary] + ["0x" + a for a in addresses],
        capture_output=True, text=True, check=True)
    current = None
    lines = proc.stdout.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        if line.startswith("0x"):
            current = line[2:].lstrip("0") or "0"
            out[current] = []
            i += 1
            continue
        function = line
        location = lines[i + 1] if i + 1 < len(lines) else "?"
        out[current].append((shorten(function), location.split(" (discriminator")[0]))
        i += 2
    return out


def shorten(name):
    name = re.sub(r"\[abi:[^\]]*\]", "", name)
    name = name.replace("std::__cxx11::basic_string<char, std::char_traits<char>, std::allocator<char> >", "std::string")
    name = name.replace("std::basic_string_view<char, std::char_traits<char> >", "std::string_view")
    name = name.replace("timestar::docstore::", "").replace("timestar::index::", "idx::").replace("timestar::", "")
    if len(name) > 150:
        name = name[:147] + "..."
    return name


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("binary")
    ap.add_argument("profile")
    ap.add_argument("--section", default=None)
    ap.add_argument("--top", type=int, default=35)
    ap.add_argument("--callers", default=None)
    ap.add_argument("--lines", default=None)
    args = ap.parse_args()

    names = {0: "(before the first section)"}
    samples = collections.defaultdict(list)
    unique = set()
    with open(args.profile) as f:
        for line in f:
            parts = line.split()
            if not parts:
                continue
            if parts[0] == "S":
                names[int(parts[1])] = " ".join(parts[2:])
            elif parts[0] == "T":
                frames = parts[2:]
                samples[int(parts[1])].append(frames)
                unique.update(a for a in frames if not a.startswith("lib"))
    table = symbolize(args.binary, {a.lstrip("0") or "0" for a in unique})

    def expand(frames):
        """Innermost-first list of (function, location)."""
        out = []
        for a in frames:
            if a.startswith("lib"):
                out.append(("[libc] " + a[4:], ""))
            else:
                out.extend(table.get(a.lstrip("0") or "0", [("??", "")]))
        return out

    for section in sorted(samples):
        title = names.get(section, str(section))
        if args.section and args.section.lower() not in title.lower():
            continue
        stacks = [expand(frames) for frames in samples[section]]
        total = len(stacks)
        self_time = collections.Counter()
        inclusive = collections.Counter()
        callers = collections.Counter()
        line_time = collections.Counter()
        for stack in stacks:
            if not stack:
                continue
            self_time[stack[0][0]] += 1
            for fn in {fn for fn, _ in stack}:
                inclusive[fn] += 1
            if args.callers:
                seen = set()
                for i, (fn, _) in enumerate(stack):
                    if args.callers in fn and i + 1 < len(stack):
                        pair = (fn, stack[i + 1][0])
                        if pair not in seen:
                            seen.add(pair)
                            callers[pair] += 1
            if args.lines and args.lines in stack[0][0]:
                line_time[stack[0]] += 1
        print(f"\n=== {title}: {total} samples ===")
        if args.callers:
            for (fn, caller), n in callers.most_common(args.top):
                print(f"  {100.0 * n / total:5.1f}%  {fn}  <-  {caller}")
            continue
        if args.lines:
            for (fn, loc), n in line_time.most_common(args.top):
                print(f"  {100.0 * n / total:5.1f}%  {loc}  {fn}")
            continue
        print("  -- self --")
        for fn, n in self_time.most_common(args.top):
            print(f"  {100.0 * n / total:5.1f}%  {fn}")
        print("  -- inclusive --")
        for fn, n in inclusive.most_common(args.top + 25):
            print(f"  {100.0 * n / total:5.1f}%  {fn}")


if __name__ == "__main__":
    sys.exit(main())
