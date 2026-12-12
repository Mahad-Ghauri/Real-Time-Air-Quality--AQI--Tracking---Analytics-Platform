#!/usr/bin/env bash
# Builds aws/flink/build/aqi-flink.zip for Managed Service for Apache Flink (PyFlink, Flink 1.20):
#   main.py                                         at the zip root
#   lib/flink-sql-connector-aws-kinesis-streams-5.1.0-1.20.jar   (Kinesis SQL connector)
# The jar is downloaded once from Maven Central into aws/flink/lib/ and its SHA-1 is checked.
# aws/flink/lib/ and aws/flink/build/ are build output (keep them out of git).
#
# Upload (done by the deploy script): aws s3 cp aws/flink/build/aqi-flink.zip \
#   s3://aqi-artifacts-<acct>/flink/aqi-flink.zip --profile aqi --region ap-southeast-2
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GROUP_PATH="org/apache/flink"
ARTIFACT="flink-sql-connector-aws-kinesis-streams"
VERSION="5.1.0-1.20"
JAR="${ARTIFACT}-${VERSION}.jar"
URL="https://repo1.maven.org/maven2/${GROUP_PATH}/${ARTIFACT}/${VERSION}/${JAR}"

mkdir -p "${HERE}/lib" "${HERE}/build"

if [[ ! -f "${HERE}/lib/${JAR}" ]]; then
  echo "Downloading ${JAR} from Maven Central"
  curl -fsSL -o "${HERE}/lib/${JAR}.part" "${URL}"
  mv "${HERE}/lib/${JAR}.part" "${HERE}/lib/${JAR}"
fi

expected_sha1="$(curl -fsSL "${URL}.sha1" | awk '{print $1}')"
actual_sha1="$(shasum -a 1 "${HERE}/lib/${JAR}" | awk '{print $1}')"
if [[ "${expected_sha1}" != "${actual_sha1}" ]]; then
  echo "SHA-1 mismatch for ${JAR} (expected ${expected_sha1}, got ${actual_sha1})" >&2
  rm -f "${HERE}/lib/${JAR}"
  exit 1
fi

python3 -m py_compile "${HERE}/main.py"

# Stage exactly the files the service needs, then zip from the staging root.
STAGE="${HERE}/build/stage"
rm -rf "${STAGE}" "${HERE}/build/aqi-flink.zip"
mkdir -p "${STAGE}/lib"
cp "${HERE}/main.py" "${STAGE}/main.py"
cp "${HERE}/lib/${JAR}" "${STAGE}/lib/${JAR}"
(cd "${STAGE}" && zip -q -r -X "${HERE}/build/aqi-flink.zip" main.py lib)
rm -rf "${STAGE}"

echo "Built ${HERE}/build/aqi-flink.zip"
unzip -l "${HERE}/build/aqi-flink.zip"
echo "Managed Flink run options: python=main.py jarfile=lib/${JAR}"
