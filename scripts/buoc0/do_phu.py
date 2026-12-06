import sys,os,gzip,csv,io
from datetime import datetime,timedelta,timezone
root=sys.argv[1]; R={}
for i,city in [(7441,'Ha Noi'),(7440,'TP.HCM')]:
    d=os.path.join(root,'locationid=%d'%i); rows={}
    for f in sorted(os.listdir(d)):
        for r in csv.DictReader(io.StringIO(gzip.open(os.path.join(d,f),'rt',encoding='utf-8').read())):
            t=datetime.fromisoformat(r['datetime']).astimezone(timezone.utc).replace(minute=0,second=0); rows[t]=float(r['value'])
    ok={t:x for t,x in rows.items() if 0<=x<=600 and x!=985}; R[i]=ok
    ts=sorted(rows); print('==',city,'| -999:',sum(1 for x in rows.values() if x==-999),'| am khac:',sum(1 for x in rows.values() if x<0 and x!=-999),'| 985:',sum(1 for x in rows.values() if x==985),'| >600 khac:',sum(1 for x in rows.values() if x>600 and x!=985))
    for y in range(2016,2026):
        a=max(datetime(y,1,1,tzinfo=timezone.utc),ts[0]); b=min(datetime(y+1,1,1,tzinfo=timezone.utc),ts[-1]+timedelta(hours=1)); exp=int((b-a).total_seconds()//3600)
        n=sum(1 for t in ok if t.year==y); print('  %d hop le %5d/%5d = %5.1f%%'%(y,n,exp,100*n/exp))
    t2=sorted(ok); v=[ok[t] for t in t2]; runs=[];k=0
    while k<len(t2):
        j=k
        while j+1<len(t2) and t2[j+1]-t2[j]==timedelta(hours=1) and v[j+1]==v[k]: j+=1
        if j-k+1>=3: runs.append((j-k+1,v[k],str(t2[k])[:13]))
        k=j+1
    print('  dung yen (gia tri hop le) >=3h:',len(runs),'>=4h:',sum(1 for r in runs if r[0]>=4),'>=6h:',sum(1 for r in runs if r[0]>=6),'dai nhat:',sorted(runs)[-3:])
    dif=sorted(abs(v[k+1]-v[k]) for k in range(len(t2)-1) if t2[k+1]-t2[k]==timedelta(hours=1))
    print('  chenh 1 gio: p50 %.1f p95 %.1f p99 %.1f p99.9 %.1f max %.1f'%tuple(dif[int(p*(len(dif)-1))] for p in (.5,.95,.99,.999,1)))
    s=sorted(v); print('  p50 %.1f p95 %.1f p99 %.1f max %.1f | so gio >100: %d'%(s[len(s)//2],s[int(.95*len(s))],s[int(.99*len(s))],s[-1],sum(1 for x in v if x>100)))
a,b=R[7441],R[7440]
for y in range(2016,2026): print(y,'ca hai hop le:',sum(1 for t in a if t.year==y and t in b))
