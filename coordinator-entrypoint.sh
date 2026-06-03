#!/bin/sh
exec ./coordinator \
  "${CBDP_FILELIST_URL:-https://db.in.tum.de/teaching/ws2425/clouddataprocessing/data/filelist.csv}" \
  "${CBDP_PORT:-4242}" \
  "${CBDP_SUBPARTITIONS:-16}"
