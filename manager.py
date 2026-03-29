#!/usr/bin/env python3
import socket
import sys
import random

PORT_MIN = 25000
PORT_MAX = 25499

peers = {}
dht_state = {
    "exists": False,
    "complete": False,
    "leader": None,
    "members": [],
    "year": None,
    "size": 0
}

manager_mode = "normal"
pending_peer = None


def in_range(p):
    return PORT_MIN <= p <= PORT_MAX


def peername_valid(name):
    return name.isalpha() and len(name) <= 15


def ports_unique(mport, pport):
    for info in peers.values():
        if info["mport"] == mport or info["pport"] == pport:
            return False
    return True


def reset_dht_state():
    global dht_state
    dht_state = {
        "exists": False,
        "complete": False,
        "leader": None,
        "members": [],
        "year": None,
        "size": 0
    }


def handle_register(parts):
    if len(parts) != 5:
        return "FAILURE"

    _, name, ip, ms, ps = parts

    try:
        mport = int(ms)
        pport = int(ps)
    except:
        return "FAILURE"

    if not peername_valid(name):
        return "FAILURE"
    if not in_range(mport) or not in_range(pport):
        return "FAILURE"
    if mport == pport:
        return "FAILURE"
    if name in peers:
        return "FAILURE"
    if not ports_unique(mport, pport):
        return "FAILURE"

    peers[name] = {
        "ip": ip,
        "mport": mport,
        "pport": pport,
        "state": "Free"
    }
    return "SUCCESS"


def handle_setup_dht(parts):
    global manager_mode

    if len(parts) != 4:
        return "FAILURE"

    _, leader, ns, ys = parts

    try:
        n = int(ns)
        yyyy = int(ys)
    except:
        return "FAILURE"

    if leader not in peers:
        return "FAILURE"
    if peers[leader]["state"] != "Free":
        return "FAILURE"
    if n < 3:
        return "FAILURE"
    if yyyy < 1950 or yyyy > 2019:
        return "FAILURE"
    if dht_state["exists"]:
        return "FAILURE"

    free_peers = [name for name, info in peers.items() if info["state"] == "Free"]
    if len(free_peers) < n:
        return "FAILURE"

    others = [name for name in free_peers if name != leader]
    if len(others) < n - 1:
        return "FAILURE"

    chosen_others = random.sample(others, n - 1)
    chosen = [leader] + chosen_others

    for name in chosen:
        peers[name]["state"] = "InDHT"
    peers[leader]["state"] = "Leader"

    dht_state["exists"] = True
    dht_state["complete"] = False
    dht_state["leader"] = leader
    dht_state["members"] = chosen[:]
    dht_state["year"] = yyyy
    dht_state["size"] = n

    manager_mode = "wait_dht_complete"

    reply = ["SUCCESS"]
    for name in chosen:
        reply.extend([name, peers[name]["ip"], str(peers[name]["pport"])])
    return " ".join(reply)


def handle_dht_complete(parts):
    global manager_mode

    if len(parts) != 2:
        return "FAILURE"
    if manager_mode != "wait_dht_complete":
        return "FAILURE"

    leader = parts[1]
    if leader != dht_state["leader"]:
        return "FAILURE"

    dht_state["complete"] = True
    manager_mode = "normal"
    return "SUCCESS"


def handle_query_dht(parts):
    if len(parts) != 2:
        return "FAILURE"

    peer_name = parts[1]

    if peer_name not in peers:
        return "FAILURE"
    if not dht_state["exists"] or not dht_state["complete"]:
        return "FAILURE"
    if peers[peer_name]["state"] != "Free":
        return "FAILURE"

    target = random.choice(dht_state["members"])
    return f"SUCCESS {target} {peers[target]['ip']} {peers[target]['pport']}"


def handle_leave_dht(parts):
    global manager_mode, pending_peer

    if len(parts) != 2:
        return "FAILURE"

    peer_name = parts[1]

    if not dht_state["exists"] or not dht_state["complete"]:
        return "FAILURE"
    if peer_name not in peers:
        return "FAILURE"
    if peers[peer_name]["state"] not in ("Leader", "InDHT"):
        return "FAILURE"

    pending_peer = peer_name
    manager_mode = "wait_rebuild"
    return "SUCCESS"


def handle_join_dht(parts):
    global manager_mode, pending_peer

    if len(parts) != 2:
        return "FAILURE"

    peer_name = parts[1]

    if not dht_state["exists"] or not dht_state["complete"]:
        return "FAILURE"
    if peer_name not in peers:
        return "FAILURE"
    if peers[peer_name]["state"] != "Free":
        return "FAILURE"

    pending_peer = peer_name
    manager_mode = "wait_rebuild"
    return "SUCCESS"


def handle_dht_rebuilt(parts):
    global manager_mode, pending_peer

    if len(parts) != 3:
        return "FAILURE"
    if manager_mode != "wait_rebuild":
        return "FAILURE"

    peer_name = parts[1]
    new_leader = parts[2]

    if peer_name != pending_peer:
        return "FAILURE"
    if new_leader not in peers:
        return "FAILURE"

    if peer_name in dht_state["members"]:
        dht_state["members"] = [x for x in dht_state["members"] if x != peer_name]
        peers[peer_name]["state"] = "Free"
    else:
        dht_state["members"].append(peer_name)
        peers[peer_name]["state"] = "InDHT"

    if new_leader not in dht_state["members"]:
        return "FAILURE"

    for name in peers:
        if name in dht_state["members"]:
            peers[name]["state"] = "InDHT"
        elif peers[name]["state"] != "Free":
            peers[name]["state"] = "Free"

    peers[new_leader]["state"] = "Leader"
    dht_state["leader"] = new_leader
    dht_state["size"] = len(dht_state["members"])
    dht_state["complete"] = True

    manager_mode = "normal"
    pending_peer = None
    return "SUCCESS"


def handle_deregister(parts):
    if len(parts) != 2:
        return "FAILURE"

    peer_name = parts[1]

    if peer_name not in peers:
        return "FAILURE"
    if peers[peer_name]["state"] != "Free":
        return "FAILURE"

    del peers[peer_name]
    return "SUCCESS"


def handle_teardown_dht(parts):
    global manager_mode

    if len(parts) != 2:
        return "FAILURE"

    peer_name = parts[1]

    if not dht_state["exists"] or not dht_state["complete"]:
        return "FAILURE"
    if peer_name != dht_state["leader"]:
        return "FAILURE"

    manager_mode = "wait_teardown_complete"
    return "SUCCESS"


def handle_teardown_complete(parts):
    global manager_mode

    if len(parts) != 2:
        return "FAILURE"
    if manager_mode != "wait_teardown_complete":
        return "FAILURE"

    peer_name = parts[1]
    if peer_name != dht_state["leader"]:
        return "FAILURE"

    for name in dht_state["members"]:
        if name in peers:
            peers[name]["state"] = "Free"

    reset_dht_state()
    manager_mode = "normal"
    return "SUCCESS"


def dispatch(parts):
    cmd = parts[0].lower()

    if manager_mode == "wait_dht_complete" and cmd != "dht-complete":
        return "FAILURE"
    if manager_mode == "wait_rebuild" and cmd != "dht-rebuilt":
        return "FAILURE"
    if manager_mode == "wait_teardown_complete" and cmd != "teardown-complete":
        return "FAILURE"

    if cmd == "register":
        return handle_register(parts)
    if cmd == "setup-dht":
        return handle_setup_dht(parts)
    if cmd == "dht-complete":
        return handle_dht_complete(parts)
    if cmd == "query-dht":
        return handle_query_dht(parts)
    if cmd == "leave-dht":
        return handle_leave_dht(parts)
    if cmd == "join-dht":
        return handle_join_dht(parts)
    if cmd == "dht-rebuilt":
        return handle_dht_rebuilt(parts)
    if cmd == "deregister":
        return handle_deregister(parts)
    if cmd == "teardown-dht":
        return handle_teardown_dht(parts)
    if cmd == "teardown-complete":
        return handle_teardown_complete(parts)

    return "FAILURE"


def main():
    if len(sys.argv) != 2:
        print("usage: ./manager.py <manager_port>")
        sys.exit(1)

    try:
        port = int(sys.argv[1])
    except:
        print("usage: ./manager.py <manager_port>")
        sys.exit(1)

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", port))
    print(f"[manager] listening on UDP port {port}")

    while True:
        data, addr = sock.recvfrom(65535)
        msg = data.decode(errors="replace").strip()
        if not msg:
            continue
        parts = msg.split()
        reply = dispatch(parts)
        sock.sendto(reply.encode(), addr)


if __name__ == "__main__":
    main()
