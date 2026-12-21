# Turing Pi 2 multicast firmware

[`bmc-rtl8370-vlan.mbox`](../firmware/turing-pi-2/bmc-rtl8370-vlan.mbox) preserves
the Turing Pi 2 BMC firmware changes used to run UDP multicast on the private
VLAN 20 network. Apply the series to the **BMC firmware source tree**, separate
from the Linux OS running on each RK1.

The series adds RTL8370 VLAN support, fixes VLAN table transfers over the
board's RTK-I2C transport, and installs `/etc/init.d/S41vlan`. The startup
script adds tagged VLAN 20 to the four node-facing ports and then enables
bridge VLAN filtering. External uplinks are outside VLAN 20. The archived
firmware notes record that this configuration survived a BMC reboot and that
UDP multicast reached the other three nodes.

## Apply the source series

The [Turing Machines BMC firmware repository](https://github.com/turing-machines/BMC-Firmware)
base is `dfb2a99e4f684486a1f32ad972c3242a575fdc52`. The series reproduces the
tree of `4463fd830947776d30f04c1af38ab845221a721f` from the
`feat/rtl8370-vlan-support` firmware branch, including its build notes and
validation records.

```sh
git clone https://github.com/turing-machines/BMC-Firmware.git
cd BMC-Firmware
git switch -c skiff-rtl8370-vlan dfb2a99e4f684486a1f32ad972c3242a575fdc52
git -c am.keepcr=false am --whitespace=nowarn \
  /path/to/skiff/firmware/turing-pi-2/bmc-rtl8370-vlan.mbox
```

The firmware checkout then contains `docs/rtl8370-vlan-plan.md` and
`docs/vlan20-application-tuning.md`. On the RK1 nodes, use the VLAN interface's
IPv4 address for Skiff's `--multicast-interface` and its peer addresses. The
validated setup used `end0.20` on `tpn1`, `end1.20` on the other nodes, and
`239.192.0.1:9400` for the multicast probe.
