// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The sample's Kconfig value, for the Rust code: it cannot read autoconf.h.

#include <zephyr/kernel.h>

const char *sample_unicast_addr(void)
{
	return CONFIG_SOMEIP_SAMPLE_UNICAST_ADDR;
}
