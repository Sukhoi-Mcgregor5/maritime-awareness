"""Builds data/shore.bin.z, data/cablemask.bin.z (distance to shore, NM), data/cables.json, data/ports.json from public datasets."""
import sys,json,zlib,numpy as np
from PIL import Image,ImageDraw
from scipy.ndimage import distance_transform_edt
src,out=sys.argv[1],sys.argv[2]
R=20 # cells/degree raster
W,H=360*R,180*R
im=Image.new('1',(W,H),0); d=ImageDraw.Draw(im)
g=json.load(open(src+'/land.geojson'))
px=lambda ring:[((x+180)*R,(90-y)*R) for x,y,*_ in ring]
for f in g['features']:
    ge=f['geometry']; polys=ge['coordinates'] if ge['type']=='MultiPolygon' else [ge['coordinates']]
    for p in polys:
        q=px(p[0]); d.polygon(q,fill=1); d.line(q+[q[0]],fill=1)
        for h in p[1:]:
            if len(h)>3: d.polygon(px(h),fill=0)
land=np.array(im,dtype=bool)
# distance per latitude band, scaling x by cos(lat); 10-degree bands with margin; wrap in longitude
res=np.zeros((H,W),np.float32); cell=60/R
pad=20*R
for b in range(0,H,5*R):
    lo,hi=max(0,b-4*R*2),min(H,b+5*R+4*R*2)
    lat=90-(b+2.5*R)/R; c=max(np.cos(np.radians(lat)),.05)
    L=np.concatenate([land[lo:hi,-pad:],land[lo:hi],land[lo:hi,:pad]],1)
    if L.any(): D=distance_transform_edt(~L,sampling=(cell,cell*c))
    else: D=np.full(L.shape,250.)
    res[b:b+5*R]=D[b-lo:b-lo+5*R,pad:pad+W]
q=np.clip(res,0,250).astype(np.uint8)[::2,::2]
open(out+'/shore.bin.z','wb').write(zlib.compress(q.tobytes(),9))
def at(la,lo): return int(q[int((90-la)*10),int((lo+180)*10)])
print(q.shape,{n:at(*p) for n,p in dict(dublin=(53.35,-6.26),irishsea=(53.5,-5.2),midatl=(45,-35),hormuz=(26.5,56.5),dover=(51,1.4),paris=(48.8,2.3)).items()})
c=json.load(open(src+'/cables.json')); fs=[]
for f in c['features']:
    ls=f['geometry']['coordinates'] if f['geometry']['type']=='MultiLineString' else [f['geometry']['coordinates']]
    fs.append({'type':'Feature','properties':{'name':f['properties'].get('name')},'geometry':{'type':'MultiLineString','coordinates':[[[round(x,3),round(y,3)] for x,y in l] for l in ls]}})
json.dump({'type':'FeatureCollection','features':fs},open(out+'/cables.json','w'),separators=(',',':'))
cm=Image.new('1',(7200,3600),0); cd=ImageDraw.Draw(cm)
for f in fs:
    for l in f['geometry']['coordinates']: cd.line([((x+180)*20,(90-y)*20) for x,y in l],fill=1,width=3)
open(out+'/cablemask.bin.z','wb').write(zlib.compress(cm.tobytes(),9))
p=json.load(open(src+'/ports.geojson'))
json.dump([[f['properties']['name'],round(f['geometry']['coordinates'][1],3),round(f['geometry']['coordinates'][0],3)] for f in p['features']],open(out+'/ports.json','w'),separators=(',',':'),ensure_ascii=False)
print(len(fs),'cables',len(p['features']),'ports')
