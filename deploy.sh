#!/bin/bash
# AUDITED 2026-12-10: cd to this directory first so the compose file is found from any working directory.
cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")" || exit 1
docker-compose -p ws up -d --build
