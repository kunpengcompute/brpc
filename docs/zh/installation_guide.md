# URMA 安装指南

在 Linux 编译机上构建启用真实 URMA 的 bRPC 共享库、HTTP 测试程序 `ub_test_http` 和性能测试程序 `ub_test_client`、`ub_test_server`。两种测试程序使用同一份 `libbrpc.so`。

## 环境与依赖

以下命令面向 openEuler 24.03 LTS SP3 / AArch64。需要支持 C++17 的编译器（例如 GCC 12）、CMake 3.16 或更高版本，以及版本匹配的 `protoc`、Protobuf 头文件和库。使用新版 Protobuf 时安装对应的 Abseil 开发包。openEuler 可用下列命令安装依赖。

```bash
sudo dnf install git gcc gcc-c++ cmake make pkgconf-pkg-config \
  protobuf-compiler protobuf-devel abseil-cpp-devel gflags-devel \
  openssl-devel zlib-devel leveldb-devel umdk-urma-devel curl jq
```

两台运行机需要相同架构、兼容的动态库，以及与本机内核驱动匹配的 UMDK 用户态库和设备 provider。URMA 需要两端位于物理可达的 UB 平面，且锁页额度足以注册内存池和队列。用 `ulimit -l` 查看当前额度。

## 获取基线并应用补丁

在编译机的同一个 Bash 终端执行。第一个目录提供补丁，第二个目录用于编译。补丁对应 BoostKit 的 master 基线。

```bash
git clone --single-branch -b brpc-urma-patch https://gitcode.com/CarbonadoRain/brpc_bk.git brpc-patches
PATCH_FILE="$PWD/brpc-patches/brpc_urma.patch"
git clone -b master https://gitcode.com/boostkit/brpc.git brpc-src
cd brpc-src
git checkout --detach 82ff823902379eb68b0875ab179995ea6a7627c8
git apply --check "$PATCH_FILE" && git apply "$PATCH_FILE"
```

## 编译 bRPC 共享库

以下命令使用 openEuler 的 SDK 路径。若 SDK 安装在其他位置，将三个变量改为本机的安装前缀、包含 `urma_api.h` 的目录和 `liburma.so` 的路径。配置成功时 CMake 显示 `URMA_USE_MOCK=OFF; using liburma`。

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

共享库位于 `$BRPC/lib/libbrpc.so`，对应头文件位于 `$BRPC/include`。

## 编译 ub_test_http

```bash
cmake -S example/ub_test_http -B build/http -DCMAKE_BUILD_TYPE=Release \
  -DBRPC_ROOT="$BRPC" -DWITH_URMA=ON -DURMA_ROOT="$SDK"
cmake --build build/http --target ub_test_http -j4
```

## 编译 ub_test

```bash
cmake -S example/ub_test -B build/perf -DCMAKE_BUILD_TYPE=Release \
  -DLINK_SO=ON -DBRPC_INCLUDE_PATH="$BRPC/include" -DBRPC_LIB="$BRPC/lib/libbrpc.so" \
  -DURMA_INCLUDE_PATH="$URMA_INC" -DURMA_LIB="$URMA_SO"
cmake --build build/perf --target ub_test_client ub_test_server -j4
```

## 部署到 A、B 两端

在编译机准备同一份运行目录，将整个 `brpc-run` 目录复制到两端的用户主目录。

```bash
mkdir -p brpc-run
cp -L "$BRPC/lib/libbrpc.so" build/http/ub_test_http \
  build/perf/ub_test_client build/perf/ub_test_server brpc-run/
```

两端分别执行以下命令。三个程序的 `libbrpc.so` 都应解析到本次分发的目录，`liburma.so` 应来自本机 SDK。若出现 `not found`，先补齐提示的运行库。随后按[快速入门](quick_start.md)运行。

```bash
cd ~/brpc-run
export LD_LIBRARY_PATH="$PWD${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
ldd ./ub_test_http ./ub_test_client ./ub_test_server | grep -E 'libbrpc|liburma|not found'
```
