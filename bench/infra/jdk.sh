#!/usr/bin/env bash
# Sourced by the scripts that need Java on a Linux machine of a run: `fetch` downloads and checks an archive, and `jdk`
# puts JDK 17 into .bin/jvm/jdk, which Java programs find as JAVA_HOME.
bench=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
JDK=17.0.21.1+2

fetch() { # URL SUM_COMMAND SUM FOLDER: unpacks it there, without its first folder; nothing if the folder is there
  [ -d "$4" ] && return
  local file=$4.download
  mkdir -p "$(dirname "$4")"
  curl -fsSL "$1" -o "$file"
  echo "$3  $file" | "$2" -c --quiet
  rm -rf "$4.new" && mkdir "$4.new"
  case $1 in
    *.zip) unzip -q "$file" -d "$4.new" && mv "$4.new"/*/* "$4.new" ;;
    *) tar xzf "$file" -C "$4.new" --strip-components=1 ;;
  esac
  mv "$4.new" "$4"
  rm "$file"
}

jdk() {
  local arch sum
  case $(uname -s)-$(uname -m) in
    Linux-aarch64) arch=aarch64 sum=1d808f4b558e9de63d8ba3ead21ffc8b9de204894eff3c19d52c1480aa17cc58 ;;
    Linux-x86_64) arch=x64 sum=0b0ac5eab6db6abaec68c9913bcddb31321e5da411c45073d520d9c125e6f7b4 ;;
    *) echo "$(basename "$0"): only for Linux machines that run benchmarks" >&2; exit 1 ;;
  esac
  fetch "https://github.com/adoptium/temurin17-binaries/releases/download/jdk-${JDK/+/%2B}/OpenJDK17U-jdk_${arch}_linux_hotspot_${JDK/+/_}.tar.gz" \
    sha256sum $sum "$bench/.bin/jvm/jdk"
  export JAVA_HOME=$bench/.bin/jvm/jdk
}
