import sys,re,gzip,io,csv,json,urllib.request,urllib.error,concurrent.futures as cf
H="https://openaq-data-archive.s3.amazonaws.com/"
lo,hi,year=int(sys.argv[1]),int(sys.argv[2]),sys.argv[3]
def get(u):
    for _ in range(3):
        try: return urllib.request.urlopen(u,timeout=25).read()
        except urllib.error.HTTPError as e:
            if e.code in(403,404): return None
        except Exception: pass
    raise RuntimeError(u)
def one(i):
    try:
        x=get(H+"?list-type=2&max-keys=1&prefix=records/csv.gz/locationid=%d/year=%s/"%(i,year)).decode()
        k=re.search(r'<Key>(.*?)</Key>',x)
        if not k: return None
        d=get(H+k.group(1)); r=list(csv.DictReader(io.StringIO(gzip.decompress(d).decode('utf-8','replace'))))
        if not r: return None
        return dict(id=i,name=r[0]['location'],lat=float(r[0]['lat']),lon=float(r[0]['lon']),params=sorted({q['parameter'] for q in r}))
    except Exception as e: return dict(id=i,err=str(e)[:80])
out=[];err=0
with cf.ThreadPoolExecutor(32) as ex:
    for r in ex.map(one,range(lo,hi)):
        if r is None: continue
        if 'err' in r: err+=1; continue
        out.append(r)
vn=[r for r in out if 8<=r['lat']<=23.5 and 102<=r['lon']<=110]
json.dump(out,open(f'scan2_{lo}_{hi}_{year}.json','w'))
print('co du lieu',year,':',len(out),'loi:',err,'trong vung VN:',len(vn))
for r in vn: print(r)
