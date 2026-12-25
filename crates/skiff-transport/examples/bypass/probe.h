#ifndef SKIFF_BYPASS_PROBE_H
#define SKIFF_BYPASS_PROBE_H

#include <stddef.h>
#include <stdint.h>

#define SKIFF_RX_BATCH 32

/* Views borrow backend buffers until the next receive or close. */
struct skiff_packet {
    const uint8_t *data;
    size_t len;
};

#endif
