#include "probe.h"

#include <bpf/bpf.h>
#include <errno.h>
#include <linux/if_xdp.h>
#include <poll.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <unistd.h>
#include <xdp/xsk.h>

/* Linux UAPI value, for sysroots with older libc socket headers. */
#ifndef SOL_XDP
#define SOL_XDP 283
#endif

#define FRAME_SIZE 2048u
#define FRAME_COUNT 256u
#define UMEM_SIZE (FRAME_SIZE * FRAME_COUNT)

struct skiff_xdp {
    void *area;
    struct xsk_umem *umem;
    struct xsk_socket *socket;
    struct xsk_ring_prod fill;
    struct xsk_ring_cons completion;
    struct xsk_ring_cons rx;
    uint64_t pending[SKIFF_RX_BATCH];
    uint32_t pending_count;
};

void skiff_xdp_close(void *context)
{
    struct skiff_xdp *probe = context;
    if (probe->socket)
        xsk_socket__delete(probe->socket);
    if (probe->umem)
        xsk_umem__delete(probe->umem);
    if (probe->area != MAP_FAILED)
        munmap(probe->area, UMEM_SIZE);
    free(probe);
}

int skiff_xdp_open(const char *interface, uint32_t queue, const char *map_path,
                   int zero_copy, void **context)
{
    struct skiff_xdp *probe = calloc(1, sizeof(*probe));
    if (!probe)
        return -ENOMEM;

    probe->area = mmap(NULL, UMEM_SIZE, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    int result = -errno;
    if (probe->area == MAP_FAILED)
        goto fail;

    const struct xsk_umem_config umem_config = {
        .fill_size = FRAME_COUNT,
        .comp_size = FRAME_COUNT,
        .frame_size = FRAME_SIZE,
    };
    result = xsk_umem__create(&probe->umem, probe->area, UMEM_SIZE,
                              &probe->fill, &probe->completion, &umem_config);
    if (result)
        goto fail;

    uint32_t index;
    if (xsk_ring_prod__reserve(&probe->fill, FRAME_COUNT, &index) != FRAME_COUNT) {
        result = -ENOBUFS;
        goto fail;
    }
    for (uint32_t i = 0; i < FRAME_COUNT; i++)
        *xsk_ring_prod__fill_addr(&probe->fill, index + i) = i * FRAME_SIZE;
    xsk_ring_prod__submit(&probe->fill, FRAME_COUNT);

    const struct xsk_socket_config socket_config = {
        .rx_size = FRAME_COUNT,
        .libbpf_flags = XSK_LIBBPF_FLAGS__INHIBIT_PROG_LOAD,
        .bind_flags = XDP_USE_NEED_WAKEUP | (zero_copy ? XDP_ZEROCOPY : XDP_COPY),
    };
    result = xsk_socket__create(&probe->socket, interface, queue, probe->umem,
                                &probe->rx, NULL, &socket_config);
    if (result)
        goto fail;

    int fd = xsk_socket__fd(probe->socket);
    struct xdp_options options = {0};
    socklen_t size = sizeof(options);
    if (getsockopt(fd, SOL_XDP, XDP_OPTIONS, &options, &size) < 0) {
        result = -errno;
        goto fail;
    }
    if (!!(options.flags & XDP_OPTIONS_ZEROCOPY) != !!zero_copy) {
        result = -EOPNOTSUPP;
        goto fail;
    }

    // Require an explicit redirect program and a free slot. The probe never
    // attaches a program or takes over an existing socket's map entry.
    int map = bpf_obj_get(map_path);
    if (map < 0) {
        result = -errno;
        goto fail;
    }
    struct bpf_map_info info = {0};
    uint32_t info_size = sizeof(info);
    if (bpf_obj_get_info_by_fd(map, &info, &info_size) < 0)
        result = -errno;
    else if (info.type != BPF_MAP_TYPE_XSKMAP || queue >= info.max_entries)
        result = -EINVAL;
    else
        result = bpf_map_update_elem(map, &queue, &fd, BPF_NOEXIST) < 0 ? -errno : 0;
    close(map);
    if (result)
        goto fail;

    *context = probe;
    return 0;

fail:
    skiff_xdp_close(probe);
    return result;
}

int skiff_xdp_receive(void *context, struct skiff_packet packets[SKIFF_RX_BATCH])
{
    struct skiff_xdp *probe = context;
    uint32_t index;
    if (probe->pending_count &&
        xsk_ring_prod__reserve(&probe->fill, probe->pending_count, &index)) {
        for (uint32_t i = 0; i < probe->pending_count; i++)
            *xsk_ring_prod__fill_addr(&probe->fill, index + i) = probe->pending[i];
        xsk_ring_prod__submit(&probe->fill, probe->pending_count);
        probe->pending_count = 0;
    }
    if (xsk_ring_prod__needs_wakeup(&probe->fill)) {
        struct pollfd fd = {.fd = xsk_socket__fd(probe->socket), .events = POLLIN};
        if (poll(&fd, 1, 0) < 0 && errno != EINTR)
            return -errno;
    }
    if (probe->pending_count)
        return 0;

    uint32_t count = xsk_ring_cons__peek(&probe->rx, SKIFF_RX_BATCH, &index);
    for (uint32_t i = 0; i < count; i++) {
        const struct xdp_desc *desc = xsk_ring_cons__rx_desc(&probe->rx, index + i);
        uint64_t offset = desc->addr % FRAME_SIZE;
        if (desc->options || desc->addr >= UMEM_SIZE || !desc->len ||
            desc->len > FRAME_SIZE - offset)
            return -EPROTO;
        packets[i] = (struct skiff_packet){
            .data = (const uint8_t *)probe->area + desc->addr, .len = desc->len,
        };
        probe->pending[i] = desc->addr - offset;
    }
    xsk_ring_cons__release(&probe->rx, count);
    probe->pending_count = count;
    return (int)count;
}
