import json,sys,statistics
from pathlib import Path
quick='--quick' in sys.argv
folder=Path('quicklogs' if quick else 'logs')
total=0; ok=True
print('Task Mode   p  W/W1       Tp(s)     alpha     Eweak    Sscaled')
for task in range(1,5):
    path=folder/f'task{task}.jsonl'
    if not path.exists(): print('Missing',path); ok=False; continue
    rows=[json.loads(x) for x in path.read_text().splitlines()]
    total+=sum(r['Tp'] for r in rows)
    for p in (1,2,4,8):
        modes=('ipc','shm') if task==4 else ('pool',)
        for mode in modes:
            rs=[r for r in rows if r['p']==p and r['mode']==mode]
            expected=1 if quick or task==4 else (3 if task==1 else 2)
            if len(rs)!=expected: ok=False; continue
            base=[r['Tp'] for r in rows if r['p']==1 and r['mode']==mode]
            if not base: ok=False; continue
            for r in rs:
                if len(r['hash'])!=64 or not r['workers'] or r['Tp']<=0: ok=False
                e=statistics.mean(base)/r['Tp']
                print(f'{task:4} {mode:5} {p:3} {r["work_ratio"]:6.2f} {r["Tp"]:11.3f} {r["alpha"]:9.5f} {e:9.4f} {r["Sscaled"]:9.4f}')
        if task==4:
            hs={r['hash'] for r in rows if r['p']==p}
            if len(hs)!=1: ok=False; print('HASH MISMATCH',p)
print(f'Cumulative measured duration: {total:.3f} s')
if total<5700 and not quick: ok=False; print('FAIL: runtime below 5700 seconds')
print('SMOKE TEST' if quick else 'VERIFICATION', 'PASS' if ok else 'FAIL')
sys.exit(0 if ok else 1)
