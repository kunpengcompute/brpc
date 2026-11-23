# Build and install bRPC with URMA

Build one shared library and three executables on a Linux host with the same architecture as the runtime hosts. Both example programs link to the same bRPC build.

## Prerequisites

The commands below assume openEuler 24.03 LTS SP3 on AArch64, a C++17 compiler such as GCC 12, and CMake 3.16 or later. Match the Protobuf headers and libraries to `protoc`. Recent Protobuf versions also need the matching Abseil development package.

```bash
sudo dnf install git gcc gcc-c++ cmake make pkgconf-pkg-config \
  protobuf-compiler protobuf-devel abseil-cpp-devel gflags-devel \
  openssl-devel zlib-devel leveldb-devel umdk-urma-devel curl jq
```

Both runtime hosts need compatible shared libraries and a UMDK userspace library and device provider that match the kernel driver. For URMA, choose endpoints on a physically connected UB plane. Check the locked-memory limit with `ulimit -l` and provision enough for the registered pools and queues.

## Get the source and apply the patch

Use one Bash shell for the build. The first clone supplies the patch and the second supplies the pinned BoostKit source.

```bash
git clone --single-branch -b brpc-urma-patch https://gitcode.com/CarbonadoRain/brpc_bk.git brpc-patches
PATCH_FILE="$PWD/brpc-patches/brpc_urma.patch"
git clone -b master https://gitcode.com/boostkit/brpc.git brpc-src
cd brpc-src
git checkout --detach 82ff823902379eb68b0875ab179995ea6a7627c8
git apply --check "$PATCH_FILE" && git apply "$PATCH_FILE"
```

## Build the bRPC shared library

Set the SDK prefix, the directory containing `urma_api.h` and the path to `liburma.so` for your distribution. The expected CMake message is `URMA_USE_MOCK=OFF; using liburma`.

```bash
SDK=/usr
URMA_INC="$SDK/include/ub/umdk/urma"
URMA_SO="$SDK/lib64/liburma.so"
cmake -S . -B build/brpc -DCMAKE_BUILD_TYPE=Release \
  -DBUILD_SHARED_LIBS=ON -DWITH_URMA=ON -DURMA_USE_MOCK=OFF \
  -DBUILD_UNIT_TESTS=OFF -DBUILD_BRPC_TOOLS=OFF -DWITH_TCMALLOC=OFF \
  -DWITH_CPU_FREQUENCY=ON -DURMA_INCLUDE_PATH="$URMA_INC" -DURMA_LIB="$URMA_SO"
cmake --build build/brpc --target brpc-shared -j8
BRPC="$PWD/build/brpc/output"
```

The library is `$BRPC/lib/libbrpc.so`. Public headers are under `$BRPC/include`.

## Build ub_test_http

```bash
cmake -S example/ub_test_http -B build/http -DCMAKE_BUILD_TYPE=Release \
  -DBRPC_ROOT="$BRPC" -DWITH_URMA=ON -DURMA_ROOT="$SDK"
cmake --build build/http --target ub_test_http -j4
```

## Build ub_test

```bash
cmake -S example/ub_test -B build/perf -DCMAKE_BUILD_TYPE=Release \
  -DLINK_SO=ON -DBRPC_INCLUDE_PATH="$BRPC/include" -DBRPC_LIB="$BRPC/lib/libbrpc.so" \
  -DURMA_INCLUDE_PATH="$URMA_INC" -DURMA_LIB="$URMA_SO"
cmake --build build/perf --target ub_test_client ub_test_server -j4
```

## Deploy on hosts A and B

Prepare the runtime directory on the build host, then copy the entire `brpc-run` directory to the user's home directory on both hosts.

```bash
mkdir -p brpc-run
cp -L "$BRPC/lib/libbrpc.so" build/http/ub_test_http \
  build/perf/ub_test_client build/perf/ub_test_server brpc-run/
```

On each host, check that every binary resolves `libbrpc.so` to the deployed copy and `liburma.so` to the local SDK. Install any dependencies reported as `not found` before running the [quick start](quick_start.md).

```bash
cd ~/brpc-run
export LD_LIBRARY_PATH="$PWD${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
ldd ./ub_test_http ./ub_test_client ./ub_test_server | grep -E 'libbrpc|liburma|not found'
```
