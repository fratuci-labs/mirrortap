#!/usr/bin/env bash
set -euo pipefail

# Compiles native Android helper executables for mirrortap (API 26+, arm64-v8a & x86_64):
#  1) libwhisper_server.so   (ggml-org/whisper.cpp whisper-server, NO models baked in; models download on demand)
#  2) libmirrortap_opusdec.so (standalone OGG/Opus -> 16 kHz mono WAV decoder via libogg + libopus + libopusfile)

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
ANDROID_HOME="${ANDROID_HOME:-${ANDROID_SDK_ROOT:-$HOME/Library/Android/sdk}}"
WHISPER_TAG="${MIRRORTAP_WHISPER_CPP_TAG:-v1.9.6}"
ABIS="${MIRRORTAP_ANDROID_ABIS:-arm64-v8a x86_64}"

JNILIBS_DIR="$ROOT_DIR/android/app/src/main/jniLibs"
CACHE_ROOT="$ROOT_DIR/.cache/android-native"
WHISPER_CACHE="$CACHE_ROOT/whisper-${WHISPER_TAG}"
OPUSDEC_CACHE="$CACHE_ROOT/opusdec-v1"
OPUSDEC_SRC="$ROOT_DIR/android/native/opusdec.c"

NDK_DIR="$(ls -d "$ANDROID_HOME"/ndk/* 2>/dev/null | sort -V | tail -n 1 || true)"
CMAKE_BIN="$(ls "$ANDROID_HOME"/cmake/*/bin/cmake 2>/dev/null | sort -V | tail -n 1 || command -v cmake || true)"
NINJA_BIN="$(ls "$ANDROID_HOME"/cmake/*/bin/ninja 2>/dev/null | sort -V | tail -n 1 || command -v ninja || true)"
NDK_LLVM_BIN="$(ls -d "$NDK_DIR"/toolchains/llvm/prebuilt/*/bin 2>/dev/null | head -n 1 || true)"
NCPU="$(sysctl -n hw.ncpu 2>/dev/null || nproc 2>/dev/null || echo 4)"

if [ -z "$NDK_DIR" ] || [ -z "$CMAKE_BIN" ] || [ -z "$NINJA_BIN" ] || [ -z "$NDK_LLVM_BIN" ]; then
  echo "ERROR: Android NDK and CMake/Ninja are required under $ANDROID_HOME" >&2
  exit 1
fi

mkdir -p "$WHISPER_CACHE" "$OPUSDEC_CACHE"

echo "==> [1/2] Building libwhisper_server.so (whisper.cpp ${WHISPER_TAG}) for: ${ABIS}"
for ABI in $ABIS; do
  mkdir -p "$JNILIBS_DIR/$ABI"
  CACHED_WS="$WHISPER_CACHE/libwhisper_server_${ABI}.so"
  if [ ! -f "$CACHED_WS" ]; then
    SRC_DIR="$WHISPER_CACHE/whisper.cpp"
    if [ ! -d "$SRC_DIR/.git" ]; then
      git clone --depth 1 --branch "$WHISPER_TAG" https://github.com/ggml-org/whisper.cpp.git "$SRC_DIR"
    fi
    BUILD_DIR="$WHISPER_CACHE/build-${ABI}"
    CMAKE_EXTRA_ARGS=()
    if [ "$ABI" = "arm64-v8a" ]; then
      CMAKE_EXTRA_ARGS=("-DCMAKE_C_FLAGS=-march=armv8-a" "-DCMAKE_CXX_FLAGS=-march=armv8-a")
    fi
    "$CMAKE_BIN" -S "$SRC_DIR" -B "$BUILD_DIR" -G Ninja \
      -DCMAKE_MAKE_PROGRAM="$NINJA_BIN" \
      -DCMAKE_TOOLCHAIN_FILE="$NDK_DIR/build/cmake/android.toolchain.cmake" \
      -DANDROID_ABI="$ABI" \
      -DANDROID_PLATFORM=android-26 \
      -DANDROID_STL=c++_static \
      -DCMAKE_BUILD_TYPE=Release \
      -DBUILD_SHARED_LIBS=OFF \
      -DGGML_OPENMP=OFF \
      -DGGML_NATIVE=OFF \
      -DGGML_BACKEND_DL=OFF \
      -DWHISPER_BUILD_TESTS=OFF \
      -DWHISPER_BUILD_EXAMPLES=ON \
      -DWHISPER_BUILD_SERVER=ON \
      ${CMAKE_EXTRA_ARGS[@]+"${CMAKE_EXTRA_ARGS[@]}"}
    "$CMAKE_BIN" --build "$BUILD_DIR" --target whisper-server -j "$NCPU"
    BUILT_WS="$(find "$BUILD_DIR" -name whisper-server -type f | head -n 1)"
    "$NDK_LLVM_BIN/llvm-strip" "$BUILT_WS" 2>/dev/null || true
    cp "$BUILT_WS" "$CACHED_WS"
  fi
  cp "$CACHED_WS" "$JNILIBS_DIR/$ABI/libwhisper_server.so"
  ls -lh "$JNILIBS_DIR/$ABI/libwhisper_server.so"
done

echo "==> [2/2] Building libmirrortap_opusdec.so (libogg + libopus + libopusfile) for: ${ABIS}"
for ABI in $ABIS; do
  mkdir -p "$JNILIBS_DIR/$ABI"
  CACHED_OD="$OPUSDEC_CACHE/libmirrortap_opusdec_${ABI}.so"
  if [ ! -f "$CACHED_OD" ] || [ "$OPUSDEC_SRC" -nt "$CACHED_OD" ]; then
    SRC_ROOT="$OPUSDEC_CACHE/src"
    mkdir -p "$SRC_ROOT"
    if [ ! -d "$SRC_ROOT/libogg-1.3.5" ]; then
      curl -fsSL https://downloads.xiph.org/releases/ogg/libogg-1.3.5.tar.gz | tar xz -C "$SRC_ROOT"
    fi
    if [ ! -d "$SRC_ROOT/opus-1.5.2" ]; then
      curl -fsSL https://downloads.xiph.org/releases/opus/opus-1.5.2.tar.gz | tar xz -C "$SRC_ROOT"
    fi
    if [ ! -d "$SRC_ROOT/opusfile-0.12" ]; then
      curl -fsSL https://downloads.xiph.org/releases/opus/opusfile-0.12.tar.gz | tar xz -C "$SRC_ROOT"
    fi

    PREFIX_DIR="$OPUSDEC_CACHE/prefix-${ABI}"
    case "$ABI" in
      arm64-v8a)
        CC_BIN="$NDK_LLVM_BIN/aarch64-linux-android26-clang"
        ARCH_CFLAGS="-O2 -march=armv8-a -fPIE"
        ;;
      x86_64)
        CC_BIN="$NDK_LLVM_BIN/x86_64-linux-android26-clang"
        ARCH_CFLAGS="-O2 -fPIE"
        ;;
      armeabi-v7a)
        CC_BIN="$NDK_LLVM_BIN/armv7a-linux-androideabi26-clang"
        ARCH_CFLAGS="-O2 -march=armv7-a -mfpu=neon -fPIE"
        ;;
      *)
        echo "ERROR: unsupported ABI $ABI" >&2
        exit 1
        ;;
    esac

    if [ ! -f "$PREFIX_DIR/lib/libogg.a" ]; then
      "$CMAKE_BIN" -S "$SRC_ROOT/libogg-1.3.5" -B "$OPUSDEC_CACHE/build-ogg-${ABI}" -G Ninja \
        -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
        -DCMAKE_MAKE_PROGRAM="$NINJA_BIN" \
        -DCMAKE_TOOLCHAIN_FILE="$NDK_DIR/build/cmake/android.toolchain.cmake" \
        -DANDROID_ABI="$ABI" \
        -DANDROID_PLATFORM=android-26 \
        -DCMAKE_BUILD_TYPE=Release \
        -DBUILD_SHARED_LIBS=OFF \
        -DINSTALL_DOCS=OFF \
        -DCMAKE_C_FLAGS="$ARCH_CFLAGS" \
        -DCMAKE_INSTALL_PREFIX="$PREFIX_DIR"
      "$CMAKE_BIN" --build "$OPUSDEC_CACHE/build-ogg-${ABI}" --target install -j "$NCPU"
    fi

    if [ ! -f "$PREFIX_DIR/lib/libopus.a" ]; then
      "$CMAKE_BIN" -S "$SRC_ROOT/opus-1.5.2" -B "$OPUSDEC_CACHE/build-opus-${ABI}" -G Ninja \
        -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
        -DCMAKE_MAKE_PROGRAM="$NINJA_BIN" \
        -DCMAKE_TOOLCHAIN_FILE="$NDK_DIR/build/cmake/android.toolchain.cmake" \
        -DANDROID_ABI="$ABI" \
        -DANDROID_PLATFORM=android-26 \
        -DCMAKE_BUILD_TYPE=Release \
        -DBUILD_SHARED_LIBS=OFF \
        -DOPUS_BUILD_PROGRAMS=OFF \
        -DOPUS_BUILD_TESTING=OFF \
        -DOPUS_BUILD_SHARED_LIBRARY=OFF \
        -DCMAKE_C_FLAGS="$ARCH_CFLAGS" \
        -DCMAKE_INSTALL_PREFIX="$PREFIX_DIR"
      "$CMAKE_BIN" --build "$OPUSDEC_CACHE/build-opus-${ABI}" --target install -j "$NCPU"
    fi

    "$CC_BIN" $ARCH_CFLAGS -pie \
      -I"$SRC_ROOT/opusfile-0.12/include" \
      -I"$SRC_ROOT/opusfile-0.12/src" \
      -I"$PREFIX_DIR/include" \
      -I"$PREFIX_DIR/include/opus" \
      "$OPUSDEC_SRC" \
      "$SRC_ROOT/opusfile-0.12/src/info.c" \
      "$SRC_ROOT/opusfile-0.12/src/internal.c" \
      "$SRC_ROOT/opusfile-0.12/src/opusfile.c" \
      "$SRC_ROOT/opusfile-0.12/src/stream.c" \
      "$PREFIX_DIR/lib/libopus.a" \
      "$PREFIX_DIR/lib/libogg.a" \
      -lm \
      -o "$CACHED_OD"
    "$NDK_LLVM_BIN/llvm-strip" "$CACHED_OD" 2>/dev/null || true
  fi
  cp "$CACHED_OD" "$JNILIBS_DIR/$ABI/libmirrortap_opusdec.so"
  ls -lh "$JNILIBS_DIR/$ABI/libmirrortap_opusdec.so"
done

echo "==> Android native Whisper & Opus binaries ready in $JNILIBS_DIR"
