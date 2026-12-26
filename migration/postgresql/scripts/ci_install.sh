#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p downloads tools
export GNUPGHOME
GNUPGHOME=$(mktemp -d)
trap 'rm -rf "$GNUPGHOME"' EXIT

download() {
  local status
  local options=(--fail --silent --show-error --location --proto '=https' --retry 3 --connect-timeout 20 --max-time 600)
  if ! status=$(curl "${options[@]}" --write-out '%{http_code}' -o "$2" "$1"); then
    [[ $status == 404 && $1 == https://downloads.apache.org/* ]] || return 1
    curl "${options[@]}" -o "$2" "https://archive.apache.org/dist/${1#https://downloads.apache.org/}"
  fi
}

verify_release() {
  local project=$1 version=$2 archive=$3
  local base=https://downloads.apache.org/$project
  download "$base/KEYS" "$GNUPGHOME/$project.keys"
  download "$base/$version/$archive.asc" "$GNUPGHOME/$archive.asc"
  gpg --batch --quiet --no-default-keyring --keyring "$GNUPGHOME/$project.gpg" --import "$GNUPGHOME/$project.keys"
  gpg --batch --no-default-keyring --keyring "$GNUPGHOME/$project.gpg" --verify "$GNUPGHOME/$archive.asc" "downloads/$archive"
}

jar() {
  local file=$1/${2##*/}
  download "https://repo.maven.apache.org/maven2/$2" "$file"
  echo "$3  $file" | sha256sum --check
}

archive=apache-seatunnel-3.1.0-bin.tar.gz
base=https://downloads.apache.org/seatunnel/3.1.0
if [[ ! -f downloads/$archive ]]; then
  download "$base/$archive" "downloads/$archive"
fi
download "$base/$archive.sha512" "downloads/$archive.sha512"
(cd downloads && sha512sum --check "$archive.sha512")
verify_release seatunnel 3.1.0 "$archive"
tar xzf "downloads/$archive" -C tools
home=tools/apache-seatunnel-3.1.0
jar "$home/connectors" org/apache/seatunnel/connector-jdbc/3.1.0/connector-jdbc-3.1.0.jar \
  ad8ad6d5a8bd1eb77e414e38e87596399fde7d1a08cf8d28b85730d7f1406653
jar "$home/connectors" org/apache/seatunnel/connector-cdc-mysql/3.1.0/connector-cdc-mysql-3.1.0.jar \
  78eadf302adb6c6ce2f7cf2e39d252983c408b758efb98cebdda5da5adcd6503
jar "$home/lib" com/mysql/mysql-connector-j/9.7.0/mysql-connector-j-9.7.0.jar \
  0353648eaa1c91e0f4020c959abf756bc866ffd583df22ae6b6f6e0cbd43eb44
jar "$home/lib" org/postgresql/postgresql/42.7.13/postgresql-42.7.13.jar \
  6e0e4cc2d8cae902084f8a2b18728b073a6fd9d1f87c9d8bff8f298c18185b93
jar downloads org/mariadb/jdbc/mariadb-java-client/3.5.10/mariadb-java-client-3.5.10.jar \
  919b8c1c771d9ee3465811462f242c9543ab401e140c64988ddbf1d8abcb18b2

if [[ $1 == 1.16.1 ]]; then
  archive=apache-fineract-bin-1.16.1.tar.gz
  if [[ ! -f downloads/$archive ]]; then
    download "https://downloads.apache.org/fineract/1.16.1/$archive" "downloads/$archive"
  fi
  verify_release fineract 1.16.1 "$archive"
  tar xzf "downloads/$archive" -C downloads --strip-components=1 apache-fineract-bin-1.16.1/fineract-provider-1.16.1.jar
fi
