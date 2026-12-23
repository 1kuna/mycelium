# Runs Intel Linux programs on an ARM Linux worker: FEX (MIT), with the
# corrections in fex.patch. Build it on an ARM machine, then put what is in
# out/ where the worker looks:
#
#   docker build --target files --output out deploy/translator
#   mv out STATE_ROOT/follow/translator
FROM ubuntu:24.04 AS build
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends clang-19 clang-tools-19 lld-19 llvm-19 cmake ninja-build \
    python3 python3-setuptools git ca-certificates pkg-config libc6-dev g++ libssl-dev >/dev/null
RUN git clone -q --depth 1 --branch FEX-2612.1 --recurse-submodules --shallow-submodules https://github.com/FEX-Emu/FEX /s \
    && test "$(git -C /s rev-parse HEAD)" = 89de358992ff7d14a789010f320d067866d9697d
COPY fex.patch /
# It brings its own libraries and is found in the same place in every job, so
# it needs nothing from the system whose files the job sees.
RUN cd /s && git apply /fex.patch && CC=clang-19 CXX=clang++-19 cmake -S . -B /b -G Ninja -DCMAKE_BUILD_TYPE=Release -DUSE_LINKER=lld-19 \
    -DENABLE_LTO=False -DBUILD_TESTING=False -DBUILD_THUNKS=False -DBUILD_FEXCONFIG=False -DENABLE_ASSERTIONS=False -DCMAKE_CXX_SCAN_FOR_MODULES=OFF \
    "-DCMAKE_EXE_LINKER_FLAGS=-Wl,--dynamic-linker=/.translator/ld-linux-aarch64.so.1 -Wl,--disable-new-dtags -Wl,-rpath,/.translator" >/dev/null \
    && ninja -C /b FEX FEXServer
RUN mkdir /o && cp /b/Bin/FEX /b/Bin/FEXServer /s/LICENSE /o/ && cd /lib/aarch64-linux-gnu \
    && cp -L ld-linux-aarch64.so.1 libc.so.6 libm.so.6 libgcc_s.so.1 libstdc++.so.6 /o/
FROM scratch AS files
COPY --from=build /o/ /
