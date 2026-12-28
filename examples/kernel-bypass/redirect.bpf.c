#include <linux/bpf.h>
#include <linux/if_ether.h>
#include <linux/ip.h>
#include <linux/udp.h>
#include <bpf/bpf_endian.h>
#include <bpf/bpf_helpers.h>

#ifndef SKIFF_GROUP
#define SKIFF_GROUP 0xefc00001 /* 239.192.0.1 */
#endif
#ifndef SKIFF_PORT
#define SKIFF_PORT 36500
#endif

struct {
    __uint(type, BPF_MAP_TYPE_XSKMAP);
    __uint(max_entries, 64);
    __type(key, __u32);
    __type(value, __u32);
} skiff_xsks SEC(".maps");

/* Keep ARP, IGMP, unicast, and unrelated flows on the kernel path. This
 * probe expects ordinary untagged, unfragmented IPv4 datagrams. */
SEC("xdp")
int skiff_redirect(struct xdp_md *ctx)
{
    void *end = (void *)(long)ctx->data_end;
    struct ethhdr *ethernet = (void *)(long)ctx->data;
    if ((void *)(ethernet + 1) > end || ethernet->h_proto != bpf_htons(ETH_P_IP))
        return XDP_PASS;
    struct iphdr *ip = (void *)(ethernet + 1);
    if ((void *)(ip + 1) > end || ip->version != 4 || ip->ihl != 5 ||
        ip->protocol != 17 || ip->daddr != bpf_htonl(SKIFF_GROUP) ||
        (ip->frag_off & bpf_htons(0x3fff)))
        return XDP_PASS;
    struct udphdr *udp = (void *)(ip + 1);
    if ((void *)(udp + 1) > end || udp->dest != bpf_htons(SKIFF_PORT))
        return XDP_PASS;
    return bpf_redirect_map(&skiff_xsks, ctx->rx_queue_index, XDP_PASS);
}

char LICENSE[] SEC("license") = "MIT";
