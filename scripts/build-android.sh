#!/bin/sh
# The server as an Android library.  usage: build-android.sh [jniLibs directory]
# Needs: the Android NDK and rustup targets aarch64-linux-android, armv7-linux-androideabi.
set -eu
cd "$(dirname "$0")/.."
out=${1:-dist/jniLibs}
sdk=${ANDROID_HOME:-$HOME/Library/Android/sdk}
ndk=${ANDROID_NDK_HOME:-$(ls -d "$sdk"/ndk/* 2>/dev/null | sort -V | tail -1)}
[ -d "$ndk" ] || { echo "no Android NDK; set ANDROID_NDK_HOME" >&2; exit 1; }
tools=$(echo "$ndk"/toolchains/llvm/prebuilt/*/bin)
api=28

build() { # rust target, clang prefix, Android ABI
  var=$(echo "$1" | tr 'a-z-' 'A-Z_')
  cc="$tools/$2$api-clang"
  env "CARGO_TARGET_${var}_LINKER=$cc" "CC_$(echo "$1" | tr - _)=$cc" "AR_$(echo "$1" | tr - _)=$tools/llvm-ar" \
    "CARGO_TARGET_${var}_RUSTFLAGS=-C link-arg=-Wl,-z,max-page-size=16384 --remap-path-prefix=$HOME=/home --remap-path-prefix=$PWD=/src" \
    cargo build --profile android --locked --target "$1" -p zlyva-android
  mkdir -p "$out/$3"
  cp "target/$1/android/libzlyva_android.so" "$out/$3/"
}

build aarch64-linux-android aarch64-linux-android arm64-v8a
build armv7-linux-androideabi armv7a-linux-androideabi armeabi-v7a
ls -l "$out"/*/
