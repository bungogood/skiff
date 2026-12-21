# Turing Pi 2 multicast

Skiff can use UDP multicast on any shared network that delivers the group
traffic. The BMC patch is for **hardware-enforced VLAN 20 isolation** on the
Turing Pi 2's RTL8370MB-CG switch. If multicast already works on the network
you intend to use, or VLAN 20 is already configured and passes the checks
below, skip the flash.

## Firmware patch

[`bmc-rtl8370-vlan.patch`](bmc-rtl8370-vlan.patch) is one
source patch for the [BMC firmware](https://github.com/turing-machines/BMC-Firmware).
It enables Linux bridge VLAN filtering and 802.1Q, adds the switch driver's
VLAN support, keeps the single-register RTK-I2C table transfers required by
the board, and installs `/etc/init.d/S41vlan`. The boot script adds tagged
VID 20 on `node1` through `node4` only, then enables filtering on `br0`.
`ge0` and `ge1` remain outside VLAN 20.

The original six-patch series, including diagnostics, historical reboot and
containment results, and tuning notes, is preserved in Skiff commit `eb7aad8`.
The slim patch was applied to the base below, and its kernel patches were
applied after the stock Realtek patch to Linux 6.8.12. The original firmware
was reboot-tested on a board; the slim variant still needs a firmware build
and on-board verification.

```sh
git clone https://github.com/turing-machines/BMC-Firmware.git
cd BMC-Firmware
git switch -c skiff-rtl8370-vlan dfb2a99e4f684486a1f32ad972c3242a575fdc52
git -c am.keepcr=false am --whitespace=nowarn \
  /path/to/skiff/firmware/turing-pi-2/bmc-rtl8370-vlan.patch
```

Follow that checkout's README to build the BMC firmware with Buildroot and
install the OTA image. Before installing a custom image, have the official SD
recovery image and BMC serial console available. To roll back the live VLAN
configuration from the BMC console, run `/etc/init.d/S41vlan stop`; this does
not persist across a reboot.

## Verify on the board

1. On the BMC, run `ip -d link show br0` and `bridge vlan show`. Expect
   `vlan_filtering 1`, tagged VID 20 on all four node ports, no VID 20 on
   `ge0` or `ge1`, and the existing management VLAN still reachable. Repeat
   after a BMC reboot.
2. On each RK1, configure a VLAN interface on the actual connected NIC
   (for example, with Netplan). The previous setup used `end0.20` on `tpn1`
   and `end1.20` on `tpn2`–`tpn4`, with `10.20.0.1/24` through
   `10.20.0.4/24` respectively, and no gateway on VLAN 20. Confirm unicast
   connectivity between all nodes using their VLAN addresses.
3. Join `239.192.0.1` on the VLAN address on each receiving node, then send
   the probe below. Check that each receiver gets the same payload from the
   expected VLAN source address. Repeat with a different sender. To test
   containment, capture on an uplink connected to an external host (or on a
   mirror of that port) and confirm that no VLAN 20 probes leave the board.
4. Run Skiff first with `udp-unicast` on those addresses, then with
   `udp-multicast` in fresh data dirs. For each run, verify that all four nodes
   report the same term, one leader, and `commit_index=1 applied_index=1`
   after a single proposal. On the VLAN interface, capture
   `udp port 9400` to check for group-destined appends and unicast vote
   traffic and append responses.

For step 3, run this on `tpn2`–`tpn4` before sending, substituting each node's
VLAN address for `10.20.0.2`:

```sh
python3 - 10.20.0.2 <<'PY'
import socket
import sys

with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
    sock.bind(("", 9400))
    membership = socket.inet_aton("239.192.0.1") + socket.inet_aton(sys.argv[1])
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, membership)
    sock.settimeout(30)
    print(sock.recvfrom(2048))
PY
```

On `tpn1`:

```sh
python3 - <<'PY'
import socket

with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
    sock.bind(("10.20.0.1", 0))
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton("10.20.0.1"))
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
    sock.sendto(b"skiff-vlan20-probe", ("239.192.0.1", 9400))
PY
```

For step 4, run this on `tpn1` and the equivalent command on each other
node, changing the local ID, interface address, and peer list. Start the
processes together. Omit `--propose` on nodes 2–4 and give those nodes longer
election timeouts (for example, min 3000 ms and max 5000 ms) so node 1 can
propose promptly. For the unicast baseline, bind each node's VLAN address
instead of `0.0.0.0`, select `udp-unicast`, and omit both multicast options.

```sh
./skiff-node --node-id 1 --bind 0.0.0.0:9400 \
  --transport udp-multicast --multicast-group 239.192.0.1:9400 \
  --multicast-interface 10.20.0.1 \
  --peer 2@10.20.0.2:9400 --peer 3@10.20.0.3:9400 --peer 4@10.20.0.4:9400 \
  --data-dir "$(mktemp -d)" --run-duration-ms 10000 --propose vlan20-smoke
```
