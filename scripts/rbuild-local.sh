#!/bin/bash
# Stand-in for the optional rbuild accelerator when it is not installed: run
# the command here, for this machine's own target. rbuild's `--mac` and
# `--pull PATH` flags only matter on a remote build host and are ignored.
while [ $# -gt 0 ]; do
	case "$1" in
	--mac) shift ;;
	--pull) shift 2 ;;
	--) shift; break ;;
	*) break ;;
	esac
done
exec "$@"
