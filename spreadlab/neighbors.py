"""Permanent IPv4 neighbors in this container's network namespace.

Large all-to-all container labs exhaust Linux's default dynamic-neighbor budget
(gc_thresh3=1024), introducing unintended losses. Permanent entries are exempt.
Uses Linux rtnetlink and container-scoped NET_ADMIN; no host sysctls are changed.
"""

import os
import socket
import struct

RTM_NEWNEIGH = 28
NLM_F_REQUEST_ACK_CREATE_REPLACE = 0x1 | 0x4 | 0x400 | 0x100
NUD_PERMANENT = 0x80
NLMSG_ERROR = 2
NDA_DST = 1
NDA_LLADDR = 2


def attribute(kind: int, value: bytes) -> bytes:
    length = 4 + len(value)
    return struct.pack("=HH", length, kind) + value + bytes((-length) % 4)


def install(entries: list[dict], interface: str = "eth0"):
    index = socket.if_nametoindex(interface)
    with socket.socket(socket.AF_NETLINK, socket.SOCK_RAW, socket.NETLINK_ROUTE) as netlink:
        netlink.bind((0, 0))
        netlink.settimeout(5)
        for sequence, entry in enumerate(entries, start=1):
            address = socket.inet_aton(entry["ip"])
            mac = bytes.fromhex(entry["mac"].replace(":", ""))
            if len(mac) != 6:
                raise ValueError("Invalid peer MAC address")
            neighbor = struct.pack("=BBHiHBB", socket.AF_INET, 0, 0, index, NUD_PERMANENT, 0, 1)
            body = neighbor + attribute(NDA_DST, address) + attribute(NDA_LLADDR, mac)
            header = struct.pack(
                "=IHHII", 16 + len(body), RTM_NEWNEIGH, NLM_F_REQUEST_ACK_CREATE_REPLACE, sequence, 0
            )
            netlink.send(header + body)
            while True:
                reply = netlink.recv(65536)
                length, kind, _, reply_sequence, _ = struct.unpack_from("=IHHII", reply)
                if reply_sequence != sequence:
                    continue
                if kind != NLMSG_ERROR or length < 20:
                    raise RuntimeError("Unexpected rtnetlink neighbor acknowledgement")
                error = struct.unpack_from("=i", reply, 16)[0]
                if error:
                    raise OSError(-error, f"Neighbor setup: {os.strerror(-error)}; NET_ADMIN is required")
                break
