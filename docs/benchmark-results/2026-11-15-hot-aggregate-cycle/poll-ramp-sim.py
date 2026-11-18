"""One relay worker's loop (claim, flush, the three waits of PollBackoff) with Poisson arrivals and fixed costs for the
claim, the mark DONE and the Kafka ack: what the loop's timing alone does to latency, with no database effect.
sim(w, d, n, k): wake on completion, done and claim, no reclaim after partial, ack keeps the poll floor. Times in ms, rate in events/s per worker.
usage: python3 poll-ramp-sim.py"""
import random, sys
INF=float('inf')
def sim(w,d,n,k=False,rate=50.0,dur=4000.0,seed=1,floor=10,ceil=100,ack=1.3,rampAfterWake=True):
    rnd=random.Random(seed); T=dur*1000
    arr=[];t=0
    while t<T:
        t+=rnd.expovariate(rate/1000); arr.append(t)
    ai=0; t=0.0; infl=[]; lat=[]; claims=0; tx=0
    cIdle=0; cDrain=0; nextClaim=-INF
    def jit(x): return max(1,x*(1+rnd.uniform(-.2,.2)))
    def idle(s): return min(ceil,floor*2**s)
    while t<T:
        claimRan = t>=nextClaim
        claimed=0; settled=0
        def do_claim(tstart,cost_rows,cost_empty):
            nonlocal ai,claims
            k=ai
            while k<len(arr) and arr[k]<=tstart: k+=1
            c=k-ai; tend=tstart+(cost_rows if c else cost_empty)
            for j in range(ai,k):
                lat.append(tend+ack-arr[j]); infl.append(tend+ack)
            ai=k; claims+=1
            return c,tend
        if d:
            acks=[a for a in infl if a<=t]
            if acks:
                infl[:]=[a for a in infl if a>t]; settled=len(acks)
                claimed,t=do_claim(t+0.9,2.1,1.0); tx+=1
            elif claimRan:
                claimed,t=do_claim(t,2.1,1.0); tx+=1
        else:
            if claimRan:
                claimed,t=do_claim(t,2.1,1.0); tx+=1
            acks=[a for a in infl if a<=t]
            if acks:
                infl[:]=[a for a in infl if a>t]; settled=len(acks); t+=2.0; tx+=1
        nin=len(infl)
        # waitAfterCycle
        if claimed>0 and n and nin>0:
            cIdle=0; nextClaim=-INF; cDrain=0; wait=5
        elif claimed>0:
            cIdle=0; nextClaim=-INF; cDrain=0; wait=0
        elif nin>0:
            if settled>0: nextClaim=-INF; cDrain=0
            elif claimRan:
                dl=idle(cDrain)
                if dl<ceil: cDrain+=1
                nextClaim=t+jit(dl)
            wait=5
        else:
            nextClaim=-INF; cDrain=0
            dl=idle(cIdle)
            if dl<ceil and not (k and settled>0): cIdle+=1
            wait=jit(dl)
        if wait>0:
            end=t+wait
            if w and infl:
                a=min(infl)
                if a<=end:
                    end=max(t,a); nextClaim=-INF
            t=end
    lat.sort(); q=lambda p: lat[int(p*len(lat))]
    return q(.5),q(.95),q(.99),claims/len(lat),tx/len(lat)
for name,(w,d,n,k) in {'A':(0,0,0,0),'W':(1,0,0,0),'D':(0,1,0,0),'N':(0,0,1,0),'B':(1,1,1,0),'K':(1,1,1,1)}.items():
    r=[sim(w,d,n,k,seed=s) for s in (1,2,3)]
    print(name,' '.join('%.1f/%.1f/%.1f'%x[:3] for x in r),' claims/ev %.2f tx/ev %.2f'%r[0][3:])
