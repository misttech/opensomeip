# Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# The Rust twin of zephyr/samples/someip_sd_client: the same program over the Rust port.
cmake_minimum_required(VERSION 3.20.0)

find_package(Zephyr REQUIRED HINTS $ENV{ZEPHYR_BASE})
project(someip_sd_client_rust)

include(${CMAKE_CURRENT_SOURCE_DIR}/../../cmake/rust_app.cmake)
opensomeip_rust_application()
target_sources(app PRIVATE src/config.c)
