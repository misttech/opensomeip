// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The C entry points of a Rust Zephyr application built with rust_app.cmake.

#include <zephyr/kernel.h>

extern int rust_main(void);

int main(void)
{
	return rust_main();
}

// k_panic() is a macro, so the Rust panic handler calls this instead.
void rust_panic_wrap(void)
{
	k_panic();
	CODE_UNREACHABLE;
}
