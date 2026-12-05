#!/usr/bin/env bash
set -euo pipefail
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
build_dir="$(mktemp -d "${TMPDIR:-/tmp}/flightsql-writer-test.XXXXXX")"
trap 'rm -rf "${build_dir}"' EXIT
read -r -a cflags <<< "$(pkg-config --cflags arrow arrow-flight arrow-flight-sql protobuf grpc++)"
read -r -a libs <<< "$(pkg-config --libs arrow arrow-flight arrow-flight-sql protobuf grpc++)"
"${CXX:-c++}" -std=c++20 -O1 -Wall -Wextra -Werror -DUSE_ARROW_FLIGHT \
  -I"${script_dir}/../src/include" "${cflags[@]}" \
  "${script_dir}/flightsql_writer_test.cpp" \
  "${script_dir}/../src/flightsql_writer.cpp" \
  "${script_dir}/../src/flightsql_read_client.cpp" \
  "${libs[@]}" -pthread -o "${build_dir}/flightsql_writer_test"
"${build_dir}/flightsql_writer_test"
