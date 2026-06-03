#!/bin/sh
exec ./worker "${CBDP_COORDINATOR:?CBDP_COORDINATOR required}" "${CBDP_PORT:-4242}"
