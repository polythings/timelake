#!/usr/bin/env bash
# Builds the writers that need a JVM (tools/jvmwriter), on a Linux machine of a run: JDK 17, Maven, and the jars go into
# .bin/jvm. Nothing else needs them; the tests don't. Prints nothing if all is there.
set -euo pipefail
source "$(dirname "$0")/jdk.sh"
to=$bench/.bin/jvm
MAVEN=3.9.16
jdk
maven_url="https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/$MAVEN/apache-maven-$MAVEN-bin.tar.gz"
fetch "$maven_url" sha512sum \
  831a8591fe20c8243b1dbe7d71e3244f31d1665b0804b2e825e38cbbe5ce0cafb8338851f90780735568773e0a6cd07bbec107cda0b896b008b861075358b6f6 "$to/maven"
stamp=$(cat "$bench"/tools/jvmwriter/pom.xml "$bench"/tools/jvmwriter/src/main/java/bench/*.java | sha256sum)
[ "$(cat "$to/stamp" 2>/dev/null)" = "$stamp" ] && exit
rm -rf "$to/lib"
"$to/maven/bin/mvn" -q -B -f "$bench/tools/jvmwriter/pom.xml" -Dmaven.repo.local="$to/repository" \
  -DbuildDirectory="$to/build" package org.apache.maven.plugins:maven-dependency-plugin:3.11.0:copy-dependencies \
  -DoutputDirectory="$to/lib" -DincludeScope=runtime
cp "$to/build/"*.jar "$to/lib/"
echo "$stamp" > "$to/stamp"
