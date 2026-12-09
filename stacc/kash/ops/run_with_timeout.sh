#!/bin/bash
# usage: run_with_timeout.sh <seconds> <cmd...>
# macOS has no coreutils timeout; perl alarm kills a hung run so the loop never stalls.
# The child runs in its own process group and the alarm kills the whole group,
# so grandchildren (e.g. a live nudge spawned by an agent mid-cycle) can not
# orphan and keep broadcasting after the wrapper has given up on the cycle.
SECS="$1"; shift
exec perl -e '
  my $secs = shift @ARGV;
  my $pid = fork();
  if (!defined $pid) { die "fork: $!" }
  if (!$pid) { setpgrp(0, 0); exec @ARGV; die "exec: $!" }
  $SIG{ALRM} = sub { kill "KILL", -$pid; exit 124 };
  alarm $secs;
  waitpid($pid, 0);
  exit($? >> 8);
' "$SECS" "$@"
