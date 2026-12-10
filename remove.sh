#!/bin/bash
# Stop and remove THIS project's container (compose project "ws"). Called by dep.sh.
# AUDITED 2026-12-10: was `docker container prune -f && docker system prune -a -f && docker-compose -p ws down -v` -
# host-wide (see ws_real_time_data's remove.sh). Scoped now; only dangling images are pruned. Run with sudo.
cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")" || exit 1
docker-compose -p ws down --remove-orphans
rc=$?
docker image prune -f >/dev/null 2>&1 || true
exit $rc
