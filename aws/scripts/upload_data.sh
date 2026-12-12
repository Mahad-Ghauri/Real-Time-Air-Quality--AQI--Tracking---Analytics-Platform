#!/usr/bin/env bash
# Upload the batch input files to the S3 raw zone.
#   data/raw/station_hour.csv + stations.csv (the real Kaggle files) if both exist,
#   otherwise data/sample/ (generated with aws/scripts/make_sample_data.py when missing).
# Targets: s3://<raw>/batch/station_hour/station_hour.csv and s3://<raw>/batch/stations/stations.csv
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

require_cmd aws python3
require_login
stack_exists "$DATALAKE_STACK" || die "stack $DATALAKE_STACK is not deployed; run aws/scripts/deploy.sh first"

RAW="$(bucket raw)"
REAL="$REPO_ROOT/data/raw"
SAMPLE="$REPO_ROOT/data/sample"

if [[ -f "$REAL/station_hour.csv" && -f "$REAL/stations.csv" ]]; then
  SRC="$REAL"; KIND="REAL Kaggle dataset (data/raw/)"
else
  SRC="$SAMPLE"; KIND="SAMPLE dataset (data/sample/): the real files are not in data/raw/"
  if [[ ! -f "$SAMPLE/station_hour.csv" || ! -f "$SAMPLE/stations.csv" ]]; then
    log "generating sample data: python3 aws/scripts/make_sample_data.py --out data/sample"
    ( cd "$REPO_ROOT" && python3 aws/scripts/make_sample_data.py --out data/sample )
  fi
  [[ -f "$SAMPLE/station_hour.csv" && -f "$SAMPLE/stations.csv" ]] || die "sample data was not generated in data/sample/"
fi

step "Uploading the $KIND"
for f in station_hour stations; do
  size="$(du -h "$SRC/$f.csv" | cut -f1)"
  log "$f.csv ($size) -> s3://$RAW/batch/$f/$f.csv"
  awsr s3 cp --only-show-errors "$SRC/$f.csv" "s3://$RAW/batch/$f/$f.csv"
done
awsr s3 ls --human-readable --recursive "s3://$RAW/batch/"

ok "Used the $KIND"
echo "Next: ./aws/scripts/run_batch.sh"
