# Turing Pi 2 multicast

Skiff can use UDP multicast on any shared network that delivers the group
traffic. This setup uses **private VLAN 20** on the Turing Pi 2's RTL8370MB-CG
switch to keep the traffic on the four RK1 ports.

## Driver support and VLAN configuration

[Turing Machines BMC firmware PR #257](https://github.com/turing-machines/BMC-Firmware/pull/257)
proposes generic 802.1Q hardware offload. It leaves VLAN membership to the
administrator. Use a BMC build with working VLAN offload for this setup.
The PR is still open, and the VLAN 20 setup below has not been verified with
its firmware.

On the BMC console, with the stock `br0` and its ports already up, add tagged
VID 20 to `node1`–`node4`. Leave `ge0`, `ge1`, and the existing management VLAN
memberships alone. If VLAN 20 is already configured, check membership before
running these commands.

```sh
(
    set -e
    for port in node1 node2 node3 node4; do
        bridge vlan add dev "$port" vid 20
    done
    ip link set br0 type bridge vlan_filtering 1
)
bridge vlan show
```

This is temporary. After verifying the setup, you can include the standalone
[`S41vlan`](S41vlan) script in your BMC build at
`tp2bmc/board/tp2bmc/overlay/etc/init.d/S41vlan` with mode `0755`. The script
is for this dedicated lab bridge: its stop path disables filtering on the
entire `br0`. Persist each RK1's VLAN interface separately, for example with
Netplan.

The previous BMC source backport is still available via
`git show b76b45c:firmware/turing-pi-2/bmc-rtl8370-vlan.patch`. It targets
BMC firmware commit `dfb2a99e4f684486a1f32ad972c3242a575fdc52` and is an
alternative to PR #257. The original diagnostics, reboot checks, and
containment results are in Skiff commit `eb7aad8`.

## Verify on the board

1. On the BMC, run `ip -d link show br0` and `bridge vlan show`. Expect
   `vlan_filtering 1`, tagged VID 20 on all four node ports, no VID 20 on
   `ge0` or `ge1`, and the existing management VLAN still reachable. Repeat
   after a BMC reboot.
2. On each RK1, configure a VLAN interface on the actual connected NIC
   (for example, with Netplan). The previous setup used `end0.20` on `tpn1`
   and `end1.20` on `tpn2`–`tpn4`, with `10.20.0.1/24` through
   `10.20.0.4/24` respectively, and no gateway on VLAN 20. For a temporary
   setup on `tpn1`, run `sudo ip link add link end0 name end0.20 type vlan id 20`,
   `sudo ip addr add 10.20.0.1/24 dev end0.20`, and
   `sudo ip link set end0.20 up`. Confirm unicast connectivity between all
   nodes using their VLAN addresses.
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

For step 4, save this as `node-1.toml` on `tpn1`. Make equivalent files on the
other nodes with their own ID, interface address, and peer list. Omit
`proposals` on nodes 2–4 and set their `election_timeout_min_ms` to 3000 and
`election_timeout_max_ms` to 5000 so node 1 can propose promptly. Start the
processes together. For the unicast baseline, bind each node's VLAN address
instead of `0.0.0.0`, select `udp-unicast`, and omit `multicast_group` and
`multicast_interface`. Use a fresh `data_dir` for each run.

```toml
node_id = 1
bind = "0.0.0.0:9400"
transport = "udp-multicast"
multicast_group = "239.192.0.1:9400"
multicast_interface = "10.20.0.1"
data_dir = "data/multicast-smoke"
run_duration_ms = 10000
proposals = ["vlan20-smoke"]

[[peers]]
id = 2
address = "10.20.0.2:9400"

[[peers]]
id = 3
address = "10.20.0.3:9400"

[[peers]]
id = 4
address = "10.20.0.4:9400"
```

```sh
./skiff-node --config node-1.toml
```
