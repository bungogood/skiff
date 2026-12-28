#include "probe.h"

#include <errno.h>
#include <stdbool.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <rte_eal.h>
#include <rte_errno.h>
#include <rte_ethdev.h>
#include <rte_mbuf.h>

struct skiff_dpdk {
    struct rte_mempool *pool;
    struct rte_mbuf *pending[SKIFF_RX_BATCH];
    uint16_t pending_count;
    uint16_t port;
    bool configured;
    bool started;
};

static atomic_flag eal_used = ATOMIC_FLAG_INIT;

static void recycle(struct skiff_dpdk *probe)
{
    for (uint16_t i = 0; i < probe->pending_count; i++)
        rte_pktmbuf_free(probe->pending[i]);
    probe->pending_count = 0;
}

void skiff_dpdk_close(void *context)
{
    struct skiff_dpdk *probe = context;
    recycle(probe);
    if (probe->started)
        rte_eth_dev_stop(probe->port);
    if (probe->configured && rte_eth_dev_close(probe->port) < 0) {
        // A failed close leaves ownership with the driver. Do not free
        // the DMA pool or tear down EAL underneath it.
        free(probe);
        return;
    }
    if (probe->pool)
        rte_mempool_free(probe->pool);
    rte_eal_cleanup();
    free(probe);
}

int skiff_dpdk_open(int argc, char **argv, void **context)
{
    if (atomic_flag_test_and_set(&eal_used))
        return -EALREADY;
    if (rte_eal_init(argc, argv) < 0)
        return rte_errno ? -rte_errno : -EIO;

    struct skiff_dpdk *probe = calloc(1, sizeof(*probe));
    if (!probe) {
        rte_eal_cleanup();
        return -ENOMEM;
    }

    int result = -ENODEV;
    if (rte_eth_dev_count_avail() != 1)
        goto fail;
    RTE_ETH_FOREACH_DEV(probe->port) {
        break;
    }

    struct rte_eth_dev_info info = {0};
    result = rte_eth_dev_info_get(probe->port, &info);
    if (result)
        goto fail;
    // AF_XDP requires paired queues even when the application only receives.
    bool paired = info.driver_name && strcmp(info.driver_name, "net_af_xdp") == 0;
    const struct rte_eth_conf conf = {0};
    result = rte_eth_dev_configure(probe->port, 1, paired ? 1 : 0, &conf);
    if (result)
        goto fail;
    probe->configured = true;

    uint16_t rx_desc = 256;
    uint16_t tx_desc = paired ? 256 : 0;
    result = rte_eth_dev_adjust_nb_rx_tx_desc(probe->port, &rx_desc, &tx_desc);
    if (result)
        goto fail;
    int socket = rte_eth_dev_socket_id(probe->port);
    if (socket < 0)
        socket = rte_socket_id();
    probe->pool = rte_pktmbuf_pool_create("skiff_rx", 8191, 0, 0,
                                         RTE_MBUF_DEFAULT_BUF_SIZE, socket);
    if (!probe->pool) {
        result = rte_errno ? -rte_errno : -ENOMEM;
        goto fail;
    }
    result = rte_eth_rx_queue_setup(probe->port, 0, rx_desc, socket, NULL, probe->pool);
    if (result)
        goto fail;
    if (paired) {
        result = rte_eth_tx_queue_setup(probe->port, 0, tx_desc, socket, NULL);
        if (result)
            goto fail;
    }
    result = rte_eth_dev_start(probe->port);
    if (result)
        goto fail;
    probe->started = true;
    result = rte_eth_allmulticast_enable(probe->port);
    if (result && result != -ENOTSUP)
        goto fail;
    *context = probe;
    return 0;

fail:
    skiff_dpdk_close(probe);
    return result;
}

int skiff_dpdk_receive(void *context, struct skiff_packet packets[SKIFF_RX_BATCH])
{
    struct skiff_dpdk *probe = context;
    recycle(probe);
    probe->pending_count = rte_eth_rx_burst(probe->port, 0, probe->pending, SKIFF_RX_BATCH);
    uint16_t valid = 0;
    for (uint16_t i = 0; i < probe->pending_count; i++) {
        const struct rte_mbuf *packet = probe->pending[i];
        if (packet->nb_segs != 1 || !packet->data_len ||
            (uint32_t)packet->data_off + packet->data_len > packet->buf_len)
            continue;
        packets[valid++] = (struct skiff_packet){
            .data = rte_pktmbuf_mtod(packet, const uint8_t *), .len = packet->data_len,
        };
    }
    return valid;
}
