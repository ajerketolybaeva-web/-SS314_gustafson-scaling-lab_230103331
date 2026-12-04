import os,time,resource,hashlib,json,math,random,argparse,getpass
from array import array
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import Pool,Process,Barrier,get_context,shared_memory

def telemetry():
    r=resource.getrusage(resource.RUSAGE_SELF)
    return dict(pid=os.getpid(),user=r.ru_utime,system=r.ru_stime,ru_maxrss=r.ru_maxrss,ru_nvcsw=r.ru_nvcsw,ru_nivcsw=r.ru_nivcsw)
def digest(x): return hashlib.sha256(repr(x).encode()).hexdigest()
def seed(i): return int(hashlib.sha256(f'{os.uname().nodename}:{getpass.getuser()}:{i}'.encode()).hexdigest(),16)
def worker(arg):
    task,n,i=arg
    rng=random.Random(seed(i)); start=time.perf_counter_ns()
    if task==1:
        total=0.
        for j in range(n):
            x=0.; action=0.
            for k in range(16):
                x+=rng.gauss(0,0.25); action+=x*x
            total+=math.exp(-action/16)
        value=total
    elif task==2:
        a=array('Q',(rng.getrandbits(64) for _ in range(n)))
        mask=(1<<64)-1
        stride=max(1,n//97)
        while math.gcd(stride,n)!=1: stride+=1
        for k in range(40):
            for j in range(n):
                index=(j*stride+k)%n
                a[index]=(a[index]*6364136223846793005+index+k)&mask
        value=hashlib.sha256(a.tobytes()).hexdigest()
    else:
        value=[]
        for j in range(n):
            h=hashlib.sha256(f'{i}:{j}'.encode()).digest()
            if h[0]<16: value.append((int.from_bytes(h[:3],'big'),int.from_bytes(h[3:11],'big')))
    return value,telemetry(),time.perf_counter_ns()-start
def force(args):
    coords,lo,hi=args
    out=[]
    for i in range(lo,hi):
        x,y=coords[i]; ax=ay=0.
        for j,(u,v) in enumerate(coords):
            if i!=j:
                dx=u-x; dy=v-y; f=(dx*dx+dy*dy+1e-6)**-1.5
                ax+=dx*f; ay+=dy*f
        out.append((x+ax*1e-5,y+ay*1e-5))
    return out,telemetry()
def shm_worker(name,n,lo,hi,barrier,q,steps):
    sh=shared_memory.SharedMemory(name=name)
    a=sh.buf.cast('d')
    for t in range(steps):
        base=(t%2)*2*n; dest=((t+1)%2)*2*n
        coords=[(a[base+2*j],a[base+2*j+1]) for j in range(n)]
        out,_=force((coords,lo,hi))
        for i,(x,y) in enumerate(out,lo): a[dest+2*i]=x; a[dest+2*i+1]=y
        barrier.wait()
    q.put(telemetry()); del a; sh.close()
def trial(task,p,n,mode='pool',steps=25):
    start=time.perf_counter_ns(); parent=telemetry()
    if task!=4:
        ex=ProcessPoolExecutor(max_workers=p)
        t0=time.perf_counter_ns()
        results=list(ex.map(worker,[(task,n,i) for i in range(p)]))
        t1=time.perf_counter_ns()
        values=[r[0] for r in results]; workers=[r[1] for r in results]
        if task==3:
            unique=sorted(set(x for part in values for x in part))
            correlations=[(a,b^d) for (a,b),(c,d) in zip(unique,unique[1:]) if a==c]
            value=(unique,correlations)
        else: value=values
        h=digest(value); ex.shutdown()
    else:
        N=max(2,round(math.sqrt(p)*n)); rng=random.Random(42)
        coords=[(rng.random(),rng.random()) for _ in range(N)]
        chunks=[(i*N//p,(i+1)*N//p) for i in range(p)]
        if mode=='ipc':
            with Pool(p) as pool:
                t0=time.perf_counter_ns()
                for _ in range(steps):
                    res=pool.map(force,[(coords,l,h) for l,h in chunks])
                    coords=[x for part,_ in res for x in part]
                workers=[w for _,w in res]
                t1=time.perf_counter_ns()
        else:
            ctx=get_context(); sh=shared_memory.SharedMemory(create=True,size=32*N)
            a=sh.buf.cast('d')
            for j,(x,y) in enumerate(coords): a[2*j]=x; a[2*j+1]=y
            barrier=ctx.Barrier(p); q=ctx.Queue()
            procs=[ctx.Process(target=shm_worker,args=(sh.name,N,l,h,barrier,q,steps)) for l,h in chunks]
            t0=time.perf_counter_ns()
            for proc in procs: proc.start()
            workers=[q.get() for _ in procs]
            for proc in procs: proc.join()
            t1=time.perf_counter_ns()
            base=(steps%2)*2*N; coords=[(a[base+2*j],a[base+2*j+1]) for j in range(N)]
            del a; sh.close(); sh.unlink(); q.close()
        h=digest(coords)
    end=time.perf_counter_ns()
    setup=(t0-start)/1e9; parallel=(t1-t0)/1e9; reduce=(end-t1)/1e9; tp=(end-start)/1e9
    alpha=(setup+reduce)/tp
    return dict(task=task,p=p,base=n,work_ratio=(round(math.sqrt(p)*n)/n)**2 if task==4 else p,mode=mode,start_ns=start,end_ns=end,Tsetup=setup,Tparallel=parallel,Treduce=reduce,Tp=tp,alpha=alpha,Sscaled=p-alpha*(p-1),hash=h,parent_before=parent,parent_after=telemetry(),workers=workers)
def main(task):
    ap=argparse.ArgumentParser(); ap.add_argument('--quick',action='store_true'); ap.add_argument('--base',type=int); args=ap.parse_args()
    target={1:195,2:150,3:150,4:160}[task]
    n=args.base or {1:5000,2:10000,3:20000,4:80}[task]
    if not args.quick and not args.base:
        for _ in range(8):
            r=trial(task,1,n,'ipc' if task==4 else 'pool')
            print('Calibration',n,r['Tp'],flush=True)
            if target*.92<=r['Tp']<=target*1.08: break
            ratio=target/max(r['Tp'],.001)
            n=max(2,round(n*min(20,ratio**(.5 if task==4 else 1))))
        else: raise RuntimeError('Calibration did not converge; rerun with adjusted --base')
    reps=1 if args.quick else (3 if task==1 else 2)
    os.makedirs('quicklogs' if args.quick else 'logs',exist_ok=True)
    path=f'{"quicklogs" if args.quick else "logs"}/task{task}.jsonl'
    if os.path.exists(path): raise SystemExit(f'{path} already exists; preserve it before rerunning')
    baseline={}
    with open(path,'x') as f:
        for p in (1,2,4,8):
            for mode in (('ipc','shm') if task==4 else ('pool',)):
                for rep in range(1 if task==4 else reps):
                    r=trial(task,p,n,mode,steps=2 if args.quick else 25)
                    r['trial']=rep+1
                    if p==1: baseline.setdefault(mode,[]).append(r['Tp'])
                    r['Eweak']=sum(baseline[mode])/len(baseline[mode])/r['Tp']
                    f.write(json.dumps(r)+'\n'); f.flush(); os.fsync(f.fileno())
                    print(task,p,mode,round(r['Tp'],3),r['hash'][:12],flush=True)
