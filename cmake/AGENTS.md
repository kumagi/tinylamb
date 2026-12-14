# `cmake/` — CTest scheduling & cross-compilation toolchains

## Key files

- `ooc_test_scheduling.cmake`: included from `CMakeLists.txt` when
  `BUILD_TESTING` is enabled to tune heavy OOC/recovery/session CTest shards.
  Uses `RESOURCE_LOCK ooc_io` and calibrated `PROCESSORS` properties (`<= 4`)
  rather than `RUN_SERIAL TRUE`, keeping unrelated CPU tests parallelizable.
- `rpi-armv7.toolchain.cmake`: ARMv7 Raspberry Pi cross-compilation toolchain
  (reads `TINYLAMB_RPI_SYSROOT`).
- `win-ucrt64.toolchain.cmake`: Windows UCRT64 MinGW cross-compilation toolchain
  (reads `TINYLAMB_WIN_SYSROOT`).
