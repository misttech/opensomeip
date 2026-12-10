// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The sample's Kconfig values, for the Rust code: it cannot read autoconf.h.

#include <zephyr/kernel.h>

uint16_t sample_client_port(void)
{
	return CONFIG_SOMEIP_SAMPLE_CLIENT_PORT;
}

const char *sample_server_addr(void)
{
	return CONFIG_SOMEIP_SAMPLE_SERVER_ADDR;
}
