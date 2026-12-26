#!/usr/bin/env bash
# Builds the writers that need a JVM (tools/jvmwriter), on a Linux machine of a run: JDK 17, Maven, and the jars go into
# .bin/jvm. Nothing else needs them; the tests don't. Prints nothing if all is there.
set -euo pipefail
bench=$(cd "$(dirname "$0")/.." && pwd)
to=$bench/.bin/jvm
JDK=17.0.21.1+2 MAVEN=3.9.16
case $(uname -s)-$(uname -m) in
  Linux-aarch64) arch=aarch64 jdk_sum=1d808f4b558e9de63d8ba3ead21ffc8b9de204894eff3c19d52c1480aa17cc58 ;;
  Linux-x86_64) arch=x64 jdk_sum=0b0ac5eab6db6abaec68c9913bcddb31321e5da411c45073d520d9c125e6f7b4 ;;
  *) echo "jvm.sh: only for Linux machines that run benchmarks" >&2; exit 1 ;;
esac
mkdir -p "$to"
fetch() { # URL SUM_COMMAND SUM FOLDER
  [ -d "$4" ] && return
  curl -fsSL "$1" -o "$to/download.tgz"
  echo "$3  $to/download.tgz" | "$2" -c --quiet
  mkdir -p "$4.new" && tar xzf "$to/download.tgz" -C "$4.new" --strip-components=1 && mv "$4.new" "$4"
  rm "$to/download.tgz"
}
jdk_url="https://github.com/adoptium/temurin17-binaries/releases/download/jdk-${JDK/+/%2B}/OpenJDK17U-jdk_${arch}_linux_hotspot_${JDK/+/_}.tar.gz"
fetch "$jdk_url" sha256sum $jdk_sum "$to/jdk"
maven_url="https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/$MAVEN/apache-maven-$MAVEN-bin.tar.gz"
fetch "$maven_url" sha512sum \
  831a8591fe20c8243b1dbe7d71e3244f31d1665b0804b2e825e38cbbe5ce0cafb8338851f90780735568773e0a6cd07bbec107cda0b896b008b861075358b6f6 "$to/maven"
stamp=$(cat "$bench"/tools/jvmwriter/pom.xml "$bench"/tools/jvmwriter/src/main/java/bench/*.java | sha256sum)
[ "$(cat "$to/stamp" 2>/dev/null)" = "$stamp" ] && exit
export JAVA_HOME=$to/jdk
rm -rf "$to/lib"
"$to/maven/bin/mvn" -q -B -f "$bench/tools/jvmwriter/pom.xml" -Dmaven.repo.local="$to/repository" \
  -DbuildDirectory="$to/build" package org.apache.maven.plugins:maven-dependency-plugin:3.11.0:copy-dependencies \
  -DoutputDirectory="$to/lib" -DincludeScope=runtime
cp "$to/build/"*.jar "$to/lib/"
echo "$stamp" > "$to/stamp"
