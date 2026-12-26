# Scans of large files on S3 past the block cache: requests of 1 MiB at once, or one long one.
import itertools, os, re, statistics, subprocess, sys, time, duckdb
root, build, rounds = sys.argv[1], sys.argv[2], int(sys.argv[3])
os.chdir('target/ab')
def run(*a):
    r = subprocess.run(a, capture_output=True, text=True)
    if r.returncode: sys.exit(f'{a}: {r.stdout[-500:]} {r.stderr[-1500:]}')
    return r
def found(pattern, text):
    m = re.search(pattern, text)
    return m if m else sys.exit(f'{pattern} is not in: {text[-800:]}')
lake = f'{root}/lake'
if subprocess.run(['aws', 's3', 'ls', f'{root}/ready'], capture_output=True).returncode:
    out = []
    for f in range(6):
        duckdb.sql(f"""COPY (SELECT to_timestamp(1767225600 + {f} * 86400 + s * 4)::TIMESTAMPTZ AS time, 'd' || lpad(d::VARCHAR, 4, '0') AS device,
          random() AS a, random() AS b, random() AS c FROM range(21600) a(s), range(400) b(d)) TO 'big{f}.parquet'""")
        out.append(f'big{f}.parquet')
    run('./' + build, '-w', lake, 'import', 'big.r', *out, '--time-column', 'time', '--series-key', 'device')
    run('./' + build, '-w', lake, 'maintain', 'big.r')
    for f in out: os.remove(f)
    open('ready', 'w').write('1'); run('aws', 's3', 'cp', '--only-show-errors', 'ready', f'{root}/ready')
print(run('./' + build, '-w', lake, 'info', 'big.r').stdout[-900:])
MB = 1 << 20
SETS = {f'{o or "no"} limit, {r or "whole"} MiB': ({}, [f'timelake_open_reads={o}', f'timelake_cache_request_bytes={r * MB}']) for r in (1, 4, 8, 0) for o in (0, 32, 64, 128, 256) if r in (1, 4) or o in (0, 64)}
SETS['cache off'] = ({}, ['timelake_cache=off', 'timelake_open_reads=0'])
SQL = {'sum of 1 column': 'SELECT sum(a) FROM big.r', 'sum of 3': 'SELECT sum(a), sum(b), sum(c) FROM big.r'}
def nstat():
    out = subprocess.run(['nstat', '-az', 'TcpRetransSegs', 'TcpActiveOpens'], capture_output=True, text=True).stdout
    return {l.split()[0]: int(l.split()[1]) for l in out.splitlines() if l and l[0] != '#'}
got = {}
for turn in range(rounds):
    cases = list(itertools.product(SQL, SETS))
    for q, name in cases if turn % 2 else reversed(cases):
        env, options = SETS[name]
        os.environ.pop('TL_OPEN', None); os.environ.update(env)
        before = nstat(); t = time.time()
        r = run('/usr/bin/time', '-f', 'TIME %e %U %S %M', './' + build, '-w', lake, *[x for s in options for x in ('-o', s)], 'sql', SQL[q], '--stats')
        w = time.time() - t; after = nstat()
        got.setdefault((q, name), []).append((w, int(found(r'requests: (\d+)', r.stderr + r.stdout)[1]), int(found(r'TIME \S+ \S+ \S+ (\d+)', r.stderr)[1]) / 1024, after['TcpActiveOpens'] - before['TcpActiveOpens'], after['TcpRetransSegs'] - before['TcpRetransSegs']))
for (q, name) in itertools.product(SQL, SETS):
    v = got[q, name]; w = sorted(x[0] for x in v)
    print(f'{q:16} {name:22} p50 {statistics.median(w):5.2f} s  p95 {w[min(len(w) - 1, int(len(w) * .95))]:5.2f}  max {w[-1]:5.2f}  peak {statistics.median(x[2] for x in v):5.0f} MiB  {v[0][1]:5} requests, {statistics.median(x[3] for x in v):5.0f} connections, {sum(x[4] for x in v):5} segments sent again, {sum(x > 4 for x in w)} of {len(w)} over 4 s')
