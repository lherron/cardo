#!/usr/bin/env python3
"""Retired 2026-11-02 (P-00919 step 6, T-12361).

A5 is closed: docs/explorations/pre-hrc-cardo-gaps.md:210 records T-11426,
commit 9cc10d1 and the measured results. The original driver remains in git
history. Its isolated stage-1 hrc document and hrc-kernel process retired;
HRC's projection moved to the praesidium kernel (kernel record r1.9).
This entry point deliberately starts no process and changes no store.
"""

if __name__ == "__main__":
    raise SystemExit("RETIRED 2026-11-02: A5 completed in T-11426 (9cc10d1); "
                     "see docs/explorations/pre-hrc-cardo-gaps.md:210")
