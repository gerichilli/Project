import sys,re,os,urllib.request,urllib.parse,concurrent.futures as cf
H="https://openaq-data-archive.s3.amazonaws.com/"
out=sys.argv[1]
def get(u):
    for _ in range(4):
        try: return urllib.request.urlopen(u,timeout=30).read()
        except Exception as e: err=e
    raise err
for i in map(int,sys.argv[2:]):
    keys=[];tok=None
    while True:
        u=H+"?list-type=2&prefix=records/csv.gz/locationid=%d/"%i+("&continuation-token="+urllib.parse.quote(tok,safe='') if tok else "")
        x=get(u).decode(); keys+=re.findall(r'<Key>(.*?)</Key>',x)
        m=re.search(r'<NextContinuationToken>(.*?)</NextContinuationToken>',x)
        if not m: break
        tok=m.group(1)
    d=os.path.join(out,"locationid=%d"%i); os.makedirs(d,exist_ok=True)
    def one(k):
        f=os.path.join(d,os.path.basename(k))
        if not os.path.exists(f): open(f,'wb').write(get(H+k))
    with cf.ThreadPoolExecutor(24) as ex: list(ex.map(one,keys))
    print(i,'so file ngay:',len(keys),keys[0].split('/')[-1],keys[-1].split('/')[-1])
