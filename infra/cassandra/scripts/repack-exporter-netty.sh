#!/bin/sh
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -eu

NETTY_VERSION=4.1.141.Final
# MAVEN_REPOSITORY_BASE lets a release build route the downloads through a
# caching repository manager; the artifact paths and checksums do not change.
MAVEN_CENTRAL_URL=${MAVEN_REPOSITORY_BASE:-https://repo1.maven.org/maven2}
MAVEN_CENTRAL_URL=${MAVEN_CENTRAL_URL%/}/io/netty
NETTY_ARTIFACTS='netty-buffer 1d9fbe43dd93c5a447ec13a9f877cfdaac17dc1da947b87439cb7d8ffbd731e3
netty-codec a4e8bcd07e74ce3300ec18af52d1c4aa46b5a33ae25a6fe9ae281f812cb131b0
netty-codec-http 2be71653e7a0214978282d95c3b41781a4386f3119ace935c9eeb52a7260812b
netty-common 27ea9204a986e08cec79ba7bedb7e9c486efdd524323d519f6ed32f7a556e3aa
netty-handler 7074ebb3e72dad0ed9fecb6ebb3f85537d263429d7812dabf5bc9bfecfe38b1b
netty-resolver 22b830f044f9c3431d18eae317036cab097ccc75f8f498673d9dc32e84226b86
netty-transport f25fec715e9d3a423df9086f5813b4b86aba53798031cb7ebac80d09188ea5cd
netty-transport-native-unix-common eb0c6fd8134ab04d4abfe9aced91ded318473322ffcefe415b76680c4e8bee02'

usage() {
    echo "usage: $0 <input-exporter.jar> <output-exporter.jar>" >&2
    exit 2
}

[ "$#" -eq 2 ] || usage
input=$1
output=$2

for tool in awk basename cp curl dirname find grep mkdir mktemp mv rm sed sha256sum sort touch unzip zip; do
    command -v "${tool}" >/dev/null 2>&1 || {
        echo "missing required command: ${tool}" >&2
        exit 1
    }
done
# Sibling of this script both in the repository and under /usr/local/bin in
# the image, so the download policy lives in one place.
fetch_verified=$(dirname -- "$0")/fetch-verified
[ -x "${fetch_verified}" ] || fetch_verified=$(dirname -- "$0")/fetch-verified.sh
[ -x "${fetch_verified}" ] || {
    echo "missing required command: fetch-verified" >&2
    exit 1
}

[ -f "${input}" ] || {
    echo "exporter input does not exist: ${input}" >&2
    exit 1
}

# The public build uses an empty placeholder when no exporter is supplied.
if [ ! -s "${input}" ]; then
    cp "${input}" "${output}"
    exit 0
fi

unzip -tq "${input}" >/dev/null

expected_modules=$(printf '%s\n' "${NETTY_ARTIFACTS}" | awk 'NF { print $1 }' | sort)
input_modules=$(
    unzip -Z1 "${input}" |
        sed -n 's#^META-INF/maven/io\.netty/\([^/]*\)/pom\.properties$#\1#p' |
        sort -u
)
[ "${input_modules}" = "${expected_modules}" ] || {
    echo "exporter Netty module set changed; refusing a partial replacement" >&2
    echo "expected modules:" >&2
    printf '%s\n' "${expected_modules}" >&2
    echo "input modules:" >&2
    printf '%s\n' "${input_modules}" >&2
    exit 1
}

work_dir=$(mktemp -d)
trap 'rm -rf "${work_dir}"' EXIT HUP INT TERM
payload_dir=${work_dir}/payload
downloads_dir=${work_dir}/downloads
mkdir -p "${payload_dir}" "${downloads_dir}"
unzip -q "${input}" -d "${payload_dir}"

exporter_metadata_dir=${payload_dir}/META-INF/maven/com.zegelin.cassandra-exporter
[ -d "${exporter_metadata_dir}" ] || {
    echo "exporter Maven metadata is missing: META-INF/maven/com.zegelin.cassandra-exporter" >&2
    exit 1
}
exporter_poms=$(find "${exporter_metadata_dir}" -name pom.xml -type f -print)
[ -n "${exporter_poms}" ] || {
    echo "exporter Maven metadata contains no pom.xml files" >&2
    exit 1
}

# Replacing shaded classes invalidates any signatures covering the input JAR.
# Remove top-level signature metadata so the JVM does not reject the repacked
# agent with a SecurityException when it reads modified entries.
find "${payload_dir}/META-INF" -maxdepth 1 -type f \
    \( -name '*.SF' -o -name '*.RSA' -o -name '*.DSA' -o -name '*.EC' -o -name 'SIG-*' \) \
    -exec rm -f {} +

# Remove the complete shaded Netty payload and its dependency metadata. The
# module-set check above makes this fail closed if the exporter gains another
# Netty module that is not pinned here.
rm -rf \
    "${payload_dir}/io/netty" \
    "${payload_dir}/META-INF/maven/io.netty" \
    "${payload_dir}/META-INF/native-image/io.netty"
rm -f \
    "${payload_dir}/META-INF/io.netty.versions.properties" \
    "${payload_dir}/META-INF/services/reactor.blockhound.integration.BlockHoundIntegration"

printf '%s\n' "${NETTY_ARTIFACTS}" |
while read -r artifact checksum; do
    [ -n "${artifact}" ] || continue
    jar=${downloads_dir}/${artifact}-${NETTY_VERSION}.jar
    "${fetch_verified}" "${checksum}" \
        "${MAVEN_CENTRAL_URL}/${artifact}/${NETTY_VERSION}/${artifact}-${NETTY_VERSION}.jar" \
        "${jar}"

    # Only copy Netty-owned entries. This keeps the exporter implementation,
    # manifest, and all unrelated shaded dependencies byte-for-byte intact.
    unzip -oq "${jar}" \
        'io/netty/*' \
        'META-INF/maven/io.netty/*' \
        -d "${payload_dir}"
    if unzip -Z1 "${jar}" | grep -q '^META-INF/native-image/io.netty/'; then
        unzip -oq "${jar}" 'META-INF/native-image/io.netty/*' -d "${payload_dir}"
    fi
    if unzip -Z1 "${jar}" |
        grep -q '^META-INF/services/reactor.blockhound.integration.BlockHoundIntegration$'; then
        unzip -oq "${jar}" \
            'META-INF/services/reactor.blockhound.integration.BlockHoundIntegration' \
            -d "${payload_dir}"
    fi
done

# The exporter POMs are scanner-visible provenance. Update only their Netty
# version declarations so they describe the dependency payload just inserted.
printf '%s\n' "${exporter_poms}" |
while read -r pom; do
    if ! awk -v version="${NETTY_VERSION}" '
        /<dependency>/ { in_dependency = 1; dependency = "" }
        in_dependency {
            dependency = dependency $0 ORS
            if (/<\/dependency>/) {
                if (dependency ~ /<groupId>io[.]netty<\/groupId>/) {
                    if (dependency ~ /<version>4[.]1[.][0-9][0-9]*[.]Final<\/version>/) {
                        sub(/<version>4[.]1[.][0-9][0-9]*[.]Final<\/version>/,
                            "<version>" version "</version>", dependency)
                        changed = 1
                    }
                }
                printf "%s", dependency
                in_dependency = 0
                next
            }
            next
        }
        { print }
        END {
            if (in_dependency || !changed) {
                exit 2
            }
        }
    ' "${pom}" > "${pom}.updated"; then
        rm -f "${pom}.updated"
        echo "unexpected exporter POM dependency layout: ${pom}" >&2
        exit 1
    fi
    mv "${pom}.updated" "${pom}"
done

output_modules=$(
    find "${payload_dir}/META-INF/maven/io.netty" -name pom.properties -type f |
        sed 's#.*/META-INF/maven/io\.netty/\([^/]*\)/pom\.properties$#\1#' |
        sort -u
)
[ "${output_modules}" = "${expected_modules}" ] || {
    echo "replacement Netty module set is incomplete" >&2
    exit 1
}

for properties in "${payload_dir}"/META-INF/maven/io.netty/*/pom.properties; do
    grep_version=$(sed -n 's/^version=//p' "${properties}")
    [ "${grep_version}" = "${NETTY_VERSION}" ] || {
        echo "unexpected Netty version in ${properties}: ${grep_version}" >&2
        exit 1
    }
done

# Netty's per-module files share this name. Combine them so Version.identify()
# can report every module from the repacked fat jar.
versions_file=${payload_dir}/META-INF/io.netty.versions.properties
: > "${versions_file}"
printf '%s\n' "${NETTY_ARTIFACTS}" |
while read -r artifact checksum; do
    [ -n "${artifact}" ] || continue
    unzip -p "${downloads_dir}/${artifact}-${NETTY_VERSION}.jar" \
        META-INF/io.netty.versions.properties >> "${versions_file}"
done

mkdir -p "$(dirname "${output}")"
output_abs=$(cd "$(dirname "${output}")" && pwd)/$(basename "${output}")
rm -f "${output_abs}"
# ZIP records DOS timestamps. Normalize them so identical inputs and pinned
# dependencies produce an identical repacked jar on every build.
find "${payload_dir}" -type f -exec touch -t 198001010000 {} +
(
    cd "${payload_dir}"
    find . -type f -print | LC_ALL=C sort | zip -Xq "${output_abs}" -@
)
unzip -tq "${output}" >/dev/null
