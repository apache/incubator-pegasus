#!/usr/bin/env bash

#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

set -e

SCRIPT_DIR=$(dirname "${BASH_SOURCE[0]}")
PROJECT_DIR=$(dirname "${SCRIPT_DIR}")
cd "${PROJECT_DIR}" || exit 1

# lint all scripts, abort if there's any warning.
function shellcheck_must_pass()
{
    if [[ $(shellcheck "$1") ]]; then
        echo "shellcheck $1 failed"
        shellcheck "$1"
        exit 1
    fi
}
shellcheck_must_pass ./scripts/ci-test.sh

# check format
sbt scalafmtSbtCheck scalafmtCheck test:scalafmtCheck

# Build and install the java-client dependency from this same source tree,
# so its version always matches the scala client's dependency declaration.
# Do NOT clone master here: master's java-client version drifts (e.g. it is
# 2.6.0-SNAPSHOT while this branch needs 2.5.1), and a released version can
# never be resolved from any remote repository.
cd ../java-client
echo "run recompile_thrift.sh"
# Run from the scripts directory like java-client/scripts/ci-test.sh does;
# recompile_thrift.sh resolves the idl files relative to its working directory.
cd scripts
./recompile_thrift.sh
cd ..
mvn clean package -DskipTests -Dcheckstyle.skip=true
mvn clean install -DskipTests -Dcheckstyle.skip=true
cd ../scala-client

# `sbt test` resolves pegasus-client from the local Maven repository, and
# coursier then looks for its dependencies' artifacts there as well. Building
# java-client may have downloaded only the POMs of some native modules, not
# their per-platform classifier jars. Resolve the whole dependency tree with
# Maven, which does reach Maven Central, so the jars are already in the local
# repository when sbt runs. (Same workaround as the scala workflow on master.)
JAVA_CLIENT_VERSION=$(mvn -q help:evaluate -Dexpression=project.version -DforceStdout -f ../java-client/pom.xml)
mvn -q dependency:get -Dartifact=org.apache.pegasus:pegasus-client:"${JAVA_CLIENT_VERSION}" \
    -Dtransitive=true -f ../java-client/pom.xml

# start pegasus onebox environment
# Use the same tools snapshot as java-client/scripts/ci-test.sh: the current
# client speaks a newer rpc protocol than the tools released with v2.0.0.
PEGASUS_PKG="pegasus-tools-2.1.SNAPSHOT-dc4c710-glibc2.17-release"
PEGASUS_PKG_URL="https://github.com/levy5307/pegasus-tools/raw/master/pegasus-tools-2.1.SNAPSHOT-dc4c710-glibc2.17-release.tar.gz"

# start pegasus onebox environment
if [ ! -f $PEGASUS_PKG.tar.gz ]; then
    wget $PEGASUS_PKG_URL
    tar xvf $PEGASUS_PKG.tar.gz
fi
cd $PEGASUS_PKG

./run.sh start_onebox -w
cd ../

if ! sbt test
then
     cd $PEGASUS_PKG
    ./run.sh list_onebox
    exit 1
fi
