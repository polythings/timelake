# Why some scans of large files take 5 s longer: connections, name look-ups with their times, and packets that the network dropped.
import collections, os, re, socket, statistics, struct, subprocess, sys, threading, time
root, build, rounds = sys.argv[1], sys.argv[2], int(sys.argv[3])
lake = f'{root}/lake'
nic = subprocess.run("ip -o route get 8.8.8.8 | sed 's/.* dev \\([^ ]*\\).*/\\1/'", shell=True, capture_output=True, text=True).stdout.strip()
print('interface', nic, '| resolv.conf:', [l.strip() for l in open('/etc/resolv.conf') if l[0] not in '#\n'])
def drops():
    out = subprocess.run(['ethtool', '-S', nic], capture_output=True, text=True).stdout
    return {k: int(v) for k, v in re.findall(r'(\w*allowance_exceeded): (\d+)', out)}
def nstat():
    out = subprocess.run(['nstat', '-az', 'TcpRetransSegs', 'TcpActiveOpens', 'UdpInErrors', 'UdpRcvbufErrors'], capture_output=True, text=True).stdout
    return {l.split()[0]: int(l.split()[1]) for l in out.splitlines() if l and l[0] != '#'}
seen = []
def listen():
    assert sys.platform == 'linux'
    s = socket.socket(socket.AF_PACKET, socket.SOCK_DGRAM, socket.ntohs(3)); s.setsockopt(socket.SOL_SOCKET, 33, 64 << 20)  # SO_RCVBUFFORCE
    while True:
        p, addr = s.recvfrom(2048); now = time.time()
        if len(p) < 40 or p[0] >> 4 != 4 or p[9] != 17: continue
        h = (p[0] & 15) * 4; sp, dp = struct.unpack('!HH', p[h:h + 4])
        if 53 not in (sp, dp) or (addr[0] == 'lo' and addr[2] == 4): continue  # on lo each packet is seen twice
        d = p[h + 8:]; ident = struct.unpack('!H', d[:2])[0]
        seen.append((now, addr[0], 'ask' if dp == 53 else 'answer', sp if dp == 53 else dp, ident, len(d)))
threading.Thread(target=listen, daemon=True).start(); time.sleep(.5)
cases = {'1 MiB': ['timelake_open_reads=0'], 'cache off': ['timelake_cache=off', 'timelake_open_reads=0'], '1 MiB, 64 open': ['timelake_open_reads=64']}
got = collections.defaultdict(list)
for turn in range(rounds):
    for name, c in cases.items():
        seen.clear(); d0, n0, t = drops(), nstat(), time.time()
        r = subprocess.run(['./' + build, '-w', lake, *[x for o in c for x in ('-o', o)], 'sql', 'SELECT sum(a), sum(b), sum(c) FROM big.r', '--stats'], capture_output=True, text=True)
        if r.returncode: sys.exit(r.stderr[-1500:])
        w = time.time() - t; time.sleep(.3); d1, n1 = drops(), nstat(); pk = list(seen)
        asks, first, answered = collections.Counter(), {}, {}
        for at, dev, what, port, ident, _ in pk:
            k = (dev, port, ident)
            if what == 'ask': asks[k] += 1; first.setdefault(k, at)
            elif k in first: answered.setdefault(k, at - first[k])
        times = sorted(answered.values()); devs = collections.Counter(k[0] for k in asks)
        peak = max((sum(1 for p in pk if p[1] == nic and a <= p[0] < a + 1) for a in sorted({round(p[0], 1) for p in pk})), default=0)
        got[name].append(w)
        print(f"{name:15} {w:6.2f} s | connections {n1['TcpActiveOpens'] - n0['TcpActiveOpens']:5} | look-ups {dict(devs)}, asked again {sum(v > 1 for v in asks.values())}, never answered {len(asks) - len(answered)}, slowest answers {[round(x, 2) for x in times[-3:]]} s, most packets in 1 s on {nic} {peak}"
              f" | dropped {({k: d1[k] - d0[k] for k in d1 if d1[k] != d0.get(k, 0)})} | {({k: n1[k] - n0[k] for k in n1 if n1[k] != n0[k] and k != 'TcpActiveOpens'})}", flush=True)
        time.sleep(1.5)
