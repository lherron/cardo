#!/usr/bin/env python3
"""Full protocol 3 grade on the product profile's shared served lifecycle.

The reference host keeps this leg independent of a product release. SCRATCH
and GEN are intentionally strings: neither names a provider descriptor.
"""
import argparse
import os
import sys

import wire_suite as suite


class ServedReference(suite.ServedLifecycle, suite.CardoProfile):
    SCRATCH = "ws-reference."
    GEN = "reference-prefix"

    def __init__(self, workdir, binary):
        super().__init__(workdir)
        self.host_binary = binary

    def make_fake(self, scratch):
        return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--log-dir", required=True)
    parser.add_argument("--prove-red", action="store_true")
    args = parser.parse_args()
    suite.V.set(3)
    os.makedirs(args.workdir, exist_ok=True)
    profile = ServedReference(args.workdir, os.path.abspath(args.binary))
    args.target, args.only, args.artifact_dir = "served-reference", None, args.workdir
    try:
        args.socket = profile.start()
        args.sockets = [args.socket]
        return (suite.prove_red if args.prove_red else suite.grade)(args, profile, args.workdir)
    finally:
        profile.stop()


if __name__ == "__main__":
    sys.exit(main())
