#!/usr/bin/env bash
# Fail an apt install step fast, and say why, when the runner has no Ubuntu package source.
#
# Some ubuntu-26.04 runners of image 20261207.23 ship an empty
# /etc/apt/sources.list.d/ubuntu.sources (actions/runner-images#15501). `apt-get update`
# then reads only packages.microsoft.com, and every install of an Ubuntu package fails with
# "Unable to locate package ...", which reads like a wrong package name. Release run
# 48639580923 (2026-12-10) lost memwaste / scaling-linux and a test shard this way.
#
# The check runs inside the existing "Install deps" steps, so a hit stays an
# infrastructure-step failure that the Release retry controller reruns on another runner
# (scripts/ci/release-retry-decide.py). Runners without that file (older images, containers)
# and runners where it has content pass unchanged.
#
# APT_SOURCES_FILE overrides the path for tests.
set -euo pipefail

sources="${APT_SOURCES_FILE:-/etc/apt/sources.list.d/ubuntu.sources}"
if [ -e "$sources" ] && [ ! -s "$sources" ]; then
  echo "::error title=Runner has no Ubuntu package source::$sources is empty on this runner (actions/runner-images#15501); apt can only see packages.microsoft.com. Infrastructure failure, not a missing package: rerun on another runner."
  exit 100
fi

# The hosted Ubuntu images also carry Microsoft's apt feed
# (/etc/apt/sources.list.d/microsoft-prod.list). No apt step here installs from it,
# and when packages.microsoft.com answers 403, `apt-get update --error-on=any` fails
# the step (#3338, #3339). Drop the feed before the update; a runner without it is
# unchanged. APT_MS_LIST_FILE sets another path for tests.
ms_list="${APT_MS_LIST_FILE:-/etc/apt/sources.list.d/microsoft-prod.list}"
if [ -e "$ms_list" ]; then
  if [ -w "$(dirname "$ms_list")" ]; then rm -f "$ms_list"; else sudo rm -f "$ms_list"; fi
  echo "apt-sources-guard: removed the unused Microsoft apt feed ($ms_list)"
fi
