import concurrent.futures, itertools, json, os, re, statistics, subprocess, sys, time, duckdb
root, builds, rounds = sys.argv[1], sys.argv[2].split(','), int(sys.argv[3])
os.chdir('target/ab')
def run(*a):
    r = subprocess.run(a, capture_output=True, text=True)
    if r.returncode: sys.exit(f'{a}: {r.stdout[-500:]} {r.stderr[-1500:]}')
    return r
lake = f'{root}/lake'
if subprocess.run(['aws', 's3', 'ls', f'{root}/ready'], capture_output=True).returncode:
    # 105.12 million readings: 2,000 devices of 100 customers, one every 10 minutes for a year. c099 has 8 devices.
    t = time.time()
    for month in range(0, 365, 30):
        days = min(30, 365 - month)
        duckdb.sql(f"""COPY (SELECT to_timestamp(1767225600 + ({month} * 144 + s) * 600)::TIMESTAMPTZ AS time,
          'c' || lpad((CASE WHEN d < 400 THEN 0 WHEN d >= 1992 THEN 99 ELSE 1 + (d - 400) * 98 // 1592 END)::VARCHAR, 3, '0') AS customer,
          'd' || lpad((d * 7919 % 2000)::VARCHAR, 6, '0') AS device, round(20 + d % 10 + 5 * sin(s / 23) + random(), 1) AS temperature,
          round(1000 + random() * 3, 1) AS pressure, round(random() * 2, 2) AS flow, (random() * 1.02)::BIGINT AS status,
          round(random() * 8, 1) AS vibration
          FROM range({days} * 144) a(s), range(2000) b(d)) TO 'm{month:03}.parquet'""")
    files = sorted(f for f in os.listdir('.') if re.fullmatch(r'm\d+\.parquet', f))
    print(run('./' + builds[0], '-w', lake, 'import', 'tenants.readings', *files, '--time-column', 'time', '--series-key', 'customer,device').stdout[-300:])
    print(run('./' + builds[0], '-w', lake, 'maintain', 'tenants.readings').stdout[-300:])
    for f in files: os.remove(f)
    open('ready', 'w').write('1'); run('aws', 's3', 'cp', '--only-show-errors', 'ready', f'{root}/ready')
    print('made in', round(time.time() - t), 's')
print(run('./' + builds[0], '-w', lake, 'info', 'tenants.readings').stdout[-1500:])
def match_in(pattern, text):
    m = re.search(pattern, text)
    return m if m else sys.exit(f'{pattern} is not in: {text[-800:]}')
SETS = json.loads(os.environ.get('SETS') or '{"default": []}')
CUSTOMERS = os.environ.get('CUSTOMERS', 'c099').split(',')
got, firsts, lost = {}, {}, {}
PAR = int(os.environ.get('PAR', '1'))  # queries at the same time, each a process of its own; `wall` is that of all
def nstat():
    out = subprocess.run(['nstat', '-az', 'TcpExtTCPSynRetrans', 'TcpRetransSegs', 'TcpActiveOpens', 'TcpExtTCPTimeouts'], capture_output=True, text=True).stdout
    return {l.split()[0]: int(l.split()[1]) for l in out.splitlines() if l and l[0] != '#'}
for turn in range(rounds):
    cases = list(itertools.product(builds, SETS, CUSTOMERS))
    for build, name, customer in cases if turn % 2 else reversed(cases):
        sets = [x for s in SETS[name] if '.' in s for x in ('--set', s)]
        store = [x for s in SETS[name] if '.' not in s and not s.startswith('TL_') for x in ('-o', s)]
        sql = f"COPY (SELECT * FROM tenants.readings WHERE customer = '{customer}') TO 'out.parquet' STORED AS PARQUET OPTIONS ('format.compression' 'zstd(3)')"
        if 'TL_HALF=1' in SETS[name]: sql = sql.replace(f"= '{customer}'", f"= '{customer}' AND time < TIMESTAMPTZ '2026-06-15'")
        for x in [k for k in os.environ if k.startswith('TL_')]: del os.environ[x]
        for x in SETS[name]:
            if x.startswith('TL_'): k, v = x.split('='); os.environ[k] = v
        before = nstat()
        t = time.time()
        few = ['taskset', '-c', os.environ['CPUS']] if os.environ.get('CPUS') else []
        def one(i): return run('/usr/bin/time', '-f', 'TIME %e %U %S %M', *few, './' + build, '-w', lake, *store, 'sql', sql.replace("'out.parquet'", f"'out{i}.parquet'"), '--stats', *sets)
        with concurrent.futures.ThreadPoolExecutor(PAR) as pool: rs = list(pool.map(one, range(PAR)))
        r = rs[turn % PAR]
        wall = time.time() - t
        m = match_in(r'TIME ([\d.]+) ([\d.]+) ([\d.]+) (\d+)', r.stderr)
        found = [(float(a) - t, b) for a, b in re.findall(r'MARK ([\d.]+) (.*)', r.stderr)]
        marks = [m for m in found if not m[1].startswith('REQ')]
        reqs = [(at, *b.split(' ', 3)[1:]) for at, b in found if b.startswith('REQ')]
        took = sorted(float(x[1]) * 1000 for x in reqs)
        errors = [x[3][:300] for x in reqs if len(x) > 3 and x[3].strip()]
        after = nstat(); delta = {k: after[k] - before[k] for k in after if after[k] != before[k]}
        firsts.setdefault((customer, name, build), []).extend(took)
        if marks and (os.environ.get('ALLMARKS') or wall > float(os.environ.get('LONG', '1.4'))): print(name, f'{wall:.2f}', ' | '.join(f'{b} {a:.3f}' for a, b in marks), f'| slowest first bytes {[round(x) for x in took[-4:]]} ms | {delta}', *errors[:3], sep='\n   ')
        elif errors: print(name, f'{wall:.2f}', len(errors), 'errors', errors[0])
        lost.setdefault((customer, name, build), []).append((delta.get('TcpExtTCPSynRetrans', 0), delta.get('TcpRetransSegs', 0), len(errors)))
        got.setdefault((customer, name, build), []).append((wall, float(m[2]) + float(m[3]), int(m[4]) / 1024, r.stderr))
for key, v in got.items():
    med = lambda i: statistics.median(x[i] for x in v)
    print(f'{key[0]} {key[1]:34} {key[2]:10} {med(0):6.2f} s (from {min(x[0] for x in v):.2f} to {max(x[0] for x in v):.2f})  cpu {med(1):5.2f}  peak {med(2):5.0f} MiB')
    walls = sorted(x[0] for x in v); q = lambda xs, p: xs[min(len(xs) - 1, int(len(xs) * p))]
    f = sorted(firsts[key]); n = lost[key]
    print(f'     wall p50 {q(walls, .5):.2f} p95 {q(walls, .95):.2f} max {walls[-1]:.2f}, {len(v)} runs' + (f'; first byte p50 {q(f, .5):.0f} p95 {q(f, .95):.0f} p99 {q(f, .99):.0f} max {f[-1]:.0f} ms, {len(f) // len(v)} requests a run' if f else '') + f'; lost SYNs {sum(x[0] for x in n)}, segments sent again {sum(x[1] for x in n)}, errors {sum(x[2] for x in n)}')
    if os.environ.get('SHOW'): print(v[-1][3][:1500])
if os.environ.get('ANALYZE'):
    r = run('./' + builds[0], '-w', lake, 'sql', f"EXPLAIN ANALYZE SELECT * FROM tenants.readings WHERE customer = '{CUSTOMERS[0]}'")
    print(re.sub(r'  +|--+', ' ', r.stdout)[:12000])
