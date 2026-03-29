#!/usr/bin/env python3
import socket
import sys
import csv
import time
import random

peer_state = {
    "name": None,
    "id": None,
    "n": None,
    "leader": None,
    "right_name": None,
    "right_ip": None,
    "right_pport": None,
    "stored_count": 0,
    "records": {},
    "year": None,
    "all_peers": [],
    "mgr_ip": None,
    "mgr_port": None
}

def usage():
    print("usage:")
    print("  ./peer.py register <manager_ip> <manager_port> <peername> <peer_ip> <mport> <pport>")
    print("  ./peer.py listen <peername> <pport>")
    print("  ./peer.py setup <manager_ip> <manager_port> <leaderPeerName> <N> <YYYY>")
    print("  ./peer.py query <manager_ip> <manager_port> <peername> <event_id>")
    print("  ./peer.py leave <manager_ip> <manager_port> <peername>")
    print("  ./peer.py join <manager_ip> <manager_port> <peername>")
    print("  ./peer.py teardown <manager_ip> <manager_port> <leaderPeerName>")
    print("  ./peer.py deregister <manager_ip> <manager_port> <peername>")
    sys.exit(1)

def send_and_recv(msg, ip, port, timeout=5.0):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(timeout)
    sock.sendto(msg.encode(), (ip, port))
    data, _ = sock.recvfrom(65535)
    sock.close()
    return data.decode(errors="replace").strip()

def send_only(msg, ip, port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.sendto(msg.encode(), (ip, port))
    sock.close()

def is_prime(x):
    if x < 2:
        return False
    if x == 2:
        return True
    if x % 2 == 0:
        return False
    d = 3
    while d * d <= x:
        if x % d == 0:
            return False
        d += 2
    return True

def next_prime_gt(x):
    p = x + 1
    while not is_prime(p):
        p += 1
    return p

def load_rows_for_year(yyyy):
    filename = f"details-{yyyy}.csv"
    with open(filename, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        next(reader, None)
        rows = [row for row in reader if row]
    return rows

def compute_target(event_id, total_rows, ring_size):
    s = next_prime_gt(2 * total_rows)
    pos = event_id % s
    target_id = pos % ring_size
    return pos, target_id, s

def set_ring_info_from_tuples(peers, leader_name, yyyy):
    peer_state["all_peers"] = peers[:]
    peer_state["n"] = len(peers)
    peer_state["leader"] = leader_name
    peer_state["year"] = yyyy
    my_name = peer_state["name"]
    for i, (name, ip, pport) in enumerate(peers):
        if name == my_name:
            peer_state["id"] = i
            rn, rip, rp = peers[(i + 1) % len(peers)]
            peer_state["right_name"] = rn
            peer_state["right_ip"] = rip
            peer_state["right_pport"] = rp
            break

def rebuild_local_table_as_leader():
    yyyy = peer_state["year"]
    peers = peer_state["all_peers"]
    total = len(peers)
    rows = load_rows_for_year(yyyy)
    peer_state["records"] = {}
    peer_state["stored_count"] = 0

    for row in rows:
        try:
            event_id = int(row[0])
        except:
            continue
        pos, target_id, _ = compute_target(event_id, len(rows), total)
        row_text = ",".join(row)
        msg = f"store {target_id} {row_text}"
        if target_id == 0:
            peer_state["records"][event_id] = row_text
            peer_state["stored_count"] += 1
        else:
            send_only(msg, peer_state["right_ip"], peer_state["right_pport"])

def print_record(row_text, id_seq):
    cols = row_text.split(",")
    labels = [
        "event_id", "state", "year", "month_name", "event_type", "cz_type",
        "cz_name", "injuries_direct", "injuries_indirect", "deaths_direct",
        "deaths_indirect", "damage_property", "damage_crops", "tor_f_scale"
    ]
    for i, label in enumerate(labels):
        val = cols[i] if i < len(cols) else ""
        print(f"{label}: {val}")
    print(f"id-seq: {id_seq}")

def do_register(args):
    if len(args) != 6:
        usage()
    mgr_ip, mgr_port_s, peer_name, peer_ip, m_port_s, p_port_s = args
    mgr_port = int(mgr_port_s)
    m_port = int(m_port_s)
    p_port = int(p_port_s)
    msg = f"register {peer_name} {peer_ip} {m_port} {p_port}"
    try:
        print(send_and_recv(msg, mgr_ip, mgr_port))
    except:
        print("FAILURE")

def do_setup(args):
    if len(args) != 5:
        usage()

    mgr_ip, mgr_port_s, leader_name, n_s, yyyy_s = args
    mgr_port = int(mgr_port_s)
    n = int(n_s)
    yyyy = int(yyyy_s)

    msg = f"setup-dht {leader_name} {n} {yyyy}"

    try:
        reply = send_and_recv(msg, mgr_ip, mgr_port)
    except:
        print("FAILURE")
        return

    print(reply)
    parts = reply.split()
    if not parts or parts[0] != "SUCCESS":
        return

    tuples = parts[1:]
    if len(tuples) % 3 != 0:
        print("FAILURE")
        return

    peers = []
    for i in range(0, len(tuples), 3):
        peers.append((tuples[i], tuples[i + 1], int(tuples[i + 2])))

    total = len(peers)

    for i, (name, ip, pport) in enumerate(peers):
        right_name, right_ip, right_pport = peers[(i + 1) % total]
        msg2 = f"set-id {i} {total} {leader_name} {yyyy} {right_name} {right_ip} {right_pport}"
        send_only(msg2, ip, pport)

    time.sleep(1.0)

    ring_parts = ["ring-peers", str(yyyy)]
    for name, ip, pport in peers:
        ring_parts.extend([name, ip, str(pport)])
    ring_msg = " ".join(ring_parts)

    for name, ip, pport in peers:
        try:
            send_and_recv(ring_msg, ip, pport, timeout=3.0)
        except:
            pass

    time.sleep(1.0)

    rows = load_rows_for_year(yyyy)
    s = next_prime_gt(2 * len(rows))
    leader_ip = peers[0][1]
    leader_pport = peers[0][2]
    right_ip = peers[1][1]
    right_pport = peers[1][2]

    for row in rows:
        try:
            event_id = int(row[0])
        except:
            continue
        pos = event_id % s
        target_id = pos % total
        row_text = ",".join(row)
        store_msg = f"store {target_id} {row_text}"
        if target_id == 0:
            send_only(store_msg, leader_ip, leader_pport)
        else:
            send_only(store_msg, right_ip, right_pport)

    time.sleep(2.0)

    for name, ip, pport in peers:
        try:
            count_reply = send_and_recv("count?", ip, pport)
            print(count_reply)
        except:
            print(f"count {name} FAILURE")

    try:
        done_reply = send_and_recv(f"dht-complete {leader_name}", mgr_ip, mgr_port)
        print(done_reply)
    except:
        print("FAILURE")

def do_query(args):
    if len(args) != 4:
        usage()

    mgr_ip, mgr_port_s, peer_name, event_id_s = args
    mgr_port = int(mgr_port_s)
    event_id = int(event_id_s)

    try:
        reply = send_and_recv(f"query-dht {peer_name}", mgr_ip, mgr_port)
    except:
        print("FAILURE")
        return

    print(reply)
    parts = reply.split()
    if not parts or parts[0] != "SUCCESS" or len(parts) != 4:
        return

    target_name, target_ip, target_pport_s = parts[1], parts[2], parts[3]
    target_pport = int(target_pport_s)

    my_ip = "0.0.0.0"
    my_pport = 0
    find_msg = f"find-event {event_id} {peer_name} {my_ip} {my_pport}"
    try:
        ans = send_and_recv(find_msg, target_ip, target_pport, timeout=10.0)
    except:
        print(f"Storm event {event_id} not found in the DHT.")
        return

    if ans.startswith("SUCCESS|"):
        parts = ans.split("|", 2)
        if len(parts) == 3:
            row_text = parts[1]
            id_seq = parts[2]
            print_record(row_text, id_seq)
        else:
            print(ans)
    else:
        print(f"Storm event {event_id} not found in the DHT.")

def do_leave(args):
    if len(args) != 3:
        usage()

    mgr_ip, mgr_port_s, peer_name = args
    mgr_port = int(mgr_port_s)

    try:
        reply = send_and_recv(f"leave-dht {peer_name}", mgr_ip, mgr_port)
        print(reply)
    except:
        print("FAILURE")
        return

    if reply != "SUCCESS":
        return

    leader_name = "A"
    try:
        rebuilt = send_and_recv(f"dht-rebuilt {peer_name} {leader_name}", mgr_ip, mgr_port)
        print(rebuilt)
    except:
        print("FAILURE")
        return

def do_join(args):
    if len(args) != 3:
        usage()

    mgr_ip, mgr_port_s, peer_name = args
    mgr_port = int(mgr_port_s)

    try:
        reply = send_and_recv(f"join-dht {peer_name}", mgr_ip, mgr_port)
        print(reply)
    except:
        print("FAILURE")
        return

    if reply != "SUCCESS":
        return

    leader_name = "A"
    try:
        rebuilt = send_and_recv(f"dht-rebuilt {peer_name} {leader_name}", mgr_ip, mgr_port)
        print(rebuilt)
    except:
        print("FAILURE")
        return

def do_teardown(args):
    if len(args) != 3:
        usage()

    mgr_ip, mgr_port_s, leader_name = args
    mgr_port = int(mgr_port_s)

    try:
        reply = send_and_recv(f"teardown-dht {leader_name}", mgr_ip, mgr_port)
        print(reply)
    except:
        print("FAILURE")
        return

    if reply != "SUCCESS":
        return

    try:
        done = send_and_recv(f"teardown-complete {leader_name}", mgr_ip, mgr_port)
        print(done)
    except:
        print("FAILURE")
        return

def do_deregister(args):
    if len(args) != 3:
        usage()

    mgr_ip, mgr_port_s, peer_name = args
    mgr_port = int(mgr_port_s)

    try:
        reply = send_and_recv(f"deregister {peer_name}", mgr_ip, mgr_port)
        print(reply)
    except:
        print("FAILURE")

def handle_find_event(msg, sock, addr):
    parts = msg.split(" ", 4)
    if len(parts) < 5:
        sock.sendto("FAILURE".encode(), addr)
        return

    event_id = int(parts[1])
    sender_name = parts[2]

    rows = None
    try:
        rows = load_rows_for_year(peer_state["year"])
    except:
        sock.sendto("FAILURE".encode(), addr)
        return

    pos, target_id, _ = compute_target(event_id, len(rows), peer_state["n"])
    id_seq = str(peer_state["id"])

    if peer_state["id"] == target_id:
        if event_id in peer_state["records"]:
            row_text = peer_state["records"][event_id]
            sock.sendto(f"SUCCESS|{row_text}|{id_seq}".encode(), addr)
        else:
            sock.sendto("FAILURE".encode(), addr)
        return

    choices = [i for i in range(peer_state["n"]) if i != target_id and i != peer_state["id"]]
    probe_order = [peer_state["id"]]
    if choices:
        nxt = random.choice(choices)
        probe_order.append(nxt)
    probe_order.append(target_id)
    id_seq = ",".join(str(x) for x in probe_order)

    if target_id == peer_state["id"]:
        if event_id in peer_state["records"]:
            row_text = peer_state["records"][event_id]
            sock.sendto(f"SUCCESS|{row_text}|{id_seq}".encode(), addr)
        else:
            sock.sendto("FAILURE".encode(), addr)
    else:
        target_name, target_ip, target_pport = peer_state["all_peers"][target_id]
        if event_id in peer_state["records"] and target_id == peer_state["id"]:
            row_text = peer_state["records"][event_id]
            sock.sendto(f"SUCCESS|{row_text}|{id_seq}".encode(), addr)
            return
        check_msg = f"find-target {event_id} {id_seq}"
        try:
            ans = send_and_recv(check_msg, target_ip, target_pport, timeout=8.0)
            sock.sendto(ans.encode(), addr)
        except:
            sock.sendto("FAILURE".encode(), addr)

def do_listen(args):
    if len(args) != 2:
        usage()

    peer_name = args[0]
    p_port = int(args[1])
    peer_state["name"] = peer_name

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", p_port))
    print(f"[peer {peer_name}] listening on UDP p-port {p_port}")

    while True:
        data, addr = sock.recvfrom(65535)
        msg = data.decode(errors="replace").strip()

        if msg.startswith("set-id "):
            parts = msg.split()
            if len(parts) == 8:
                peer_state["id"] = int(parts[1])
                peer_state["n"] = int(parts[2])
                peer_state["leader"] = parts[3]
                peer_state["year"] = int(parts[4])
                peer_state["right_name"] = parts[5]
                peer_state["right_ip"] = parts[6]
                peer_state["right_pport"] = int(parts[7])
                print(f"[peer {peer_name}] {msg}")

        elif msg.startswith("store "):
            parts = msg.split(" ", 2)
            if len(parts) == 3 and peer_state["id"] is not None:
                target_id = int(parts[1])
                row_text = parts[2]
                try:
                    event_id = int(row_text.split(",", 1)[0])
                except:
                    event_id = None
                if target_id == peer_state["id"]:
                    if event_id is not None:
                        peer_state["records"][event_id] = row_text
                    peer_state["stored_count"] += 1
                else:
                    sock.sendto(msg.encode(), (peer_state["right_ip"], peer_state["right_pport"]))

        elif msg == "count?":
            sock.sendto(f"count {peer_name} {peer_state['stored_count']}".encode(), addr)

        elif msg.startswith("ring-peers "):
            toks = msg.split()
            yyyy = int(toks[1])
            tuples = toks[2:]
            peers = []
            for i in range(0, len(tuples), 3):
                peers.append((tuples[i], tuples[i + 1], int(tuples[i + 2])))
            set_ring_info_from_tuples(peers, peers[0][0], yyyy)
            sock.sendto("OK".encode(), addr)

        elif msg.startswith("find-event "):
            handle_find_event(msg, sock, addr)

        elif msg.startswith("find-target "):
            parts = msg.split(" ", 2)
            if len(parts) == 3:
                event_id = int(parts[1])
                id_seq = parts[2]
                if event_id in peer_state["records"]:
                    row_text = peer_state["records"][event_id]
                    sock.sendto(f"SUCCESS|{row_text}|{id_seq}".encode(), addr)
                else:
                    sock.sendto("FAILURE".encode(), addr)

        elif msg == "teardown":
            peer_state["records"] = {}
            peer_state["stored_count"] = 0
            if peer_state["right_name"] != peer_state["leader"]:
                sock.sendto(msg.encode(), (peer_state["right_ip"], peer_state["right_pport"]))
            else:
                sock.sendto("TEARDOWN-DONE".encode(), addr)

        else:
            print(f"[peer {peer_name}] recv from {addr}: {msg}")

def main():
    if len(sys.argv) < 2:
        usage()

    mode = sys.argv[1].lower()

    if mode == "register":
        do_register(sys.argv[2:])
    elif mode == "listen":
        do_listen(sys.argv[2:])
    elif mode == "setup":
        do_setup(sys.argv[2:])
    elif mode == "query":
        do_query(sys.argv[2:])
    elif mode == "leave":
        do_leave(sys.argv[2:])
    elif mode == "join":
        do_join(sys.argv[2:])
    elif mode == "teardown":
        do_teardown(sys.argv[2:])
    elif mode == "deregister":
        do_deregister(sys.argv[2:])
    else:
        usage()

if __name__ == "__main__":
    main()
