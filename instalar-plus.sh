#!/usr/bin/env bash
# A prévia usa o instalador oficial em modo local e não abre conta.
set -eu
cd "$(dirname "${BASH_SOURCE[0]}")"
exec bash ./install.sh --plus --yes "$@"
