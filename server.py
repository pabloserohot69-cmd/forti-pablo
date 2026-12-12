#!/usr/bin/env python3
# Monstruito backend seguro: PBKDF2, tokens aleatorios, consultas parametrizadas.
# Persistencia: si existe DATABASE_URL (postgres:// o postgresql://, ej. Neon) se usa
# Postgres persistente (cuentas/chat sobreviven a reinicios de Render).
# Sin DATABASE_URL se usa SQLite local (solo pruebas; en Render /tmp se borra).
# Fotos v7: si hay almacén S3-compatible configurado (Cloudflare R2 o Backblaze B2)
# las fotos nuevas van al bucket y en la DB queda solo la clave (forti-photo:<clave>);
# sin S3 se guardan como data URI base64 en la DB, como en v6. Las fotos antiguas
# base64 se siguen viendo en ambos modos. Claves S3 solo en variables de entorno
# del servidor (Render Environment), nunca en GitHub ni en la APK.
import os, json, logging, sqlite3, traceback, hashlib, hmac, secrets, base64, time, math, random, threading, re, io, gzip, socket, ipaddress
import urllib.request, urllib.error
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, quote, parse_qsl, unquote, urlencode
try:
 from PIL import Image
except Exception:
 Image=None
try:
 import segno
except Exception:
 segno=None
DB=os.environ.get("FORTI_DB","/tmp/forti.db")
DATABASE_URL=os.environ.get("DATABASE_URL","").strip()
USE_PG=DATABASE_URL.startswith(("postgres://","postgresql://"))
if USE_PG:
 import psycopg
 from psycopg.rows import dict_row
 DB_INTEGRITY_ERRORS=(sqlite3.IntegrityError,psycopg.errors.UniqueViolation)
else:
 DB_INTEGRITY_ERRORS=(sqlite3.IntegrityError,)
def _env(*names):
 for n in names:
  v=os.environ.get(n,"").strip()
  if v: return v
 return ""
S3_ENDPOINT=_env("S3_ENDPOINT","R2_ENDPOINT").rstrip("/")
S3_BUCKET=_env("S3_BUCKET","R2_BUCKET")
S3_ACCESS_KEY=_env("S3_ACCESS_KEY_ID","R2_ACCESS_KEY_ID","AWS_ACCESS_KEY_ID")
S3_SECRET_KEY=_env("S3_SECRET_ACCESS_KEY","R2_SECRET_ACCESS_KEY","AWS_SECRET_ACCESS_KEY")
S3_REGION=_env("S3_REGION","R2_REGION") or "auto"
S3_PUBLIC_BASE=_env("S3_PUBLIC_BASE_URL","R2_PUBLIC_BASE_URL").rstrip("/")
USE_S3=bool(S3_ENDPOINT and S3_BUCKET and S3_ACCESS_KEY and S3_SECRET_KEY)
PHOTO_PREFIX="forti-photo:"
_PHOTO_KEY_RE=re.compile(r"^photos/[a-f0-9]{32}\.jpg$")
# v10 Monstruito: vídeos, reacciones, historias, grupos, guardados, llamadas/directos
# (señalización WebRTC en memoria) y adjuntos/notas de voz en mensajes.
VIDEO_PREFIX="onda-video:"
_VIDEO_KEY_RE=re.compile(r"^videos/[a-f0-9]{32}\.(mp4|webm)$")
MEDIA_PREFIX="monstruito-media:"
_MEDIA_RE=re.compile(r"^[a-f0-9]{64}$")
_MEDIA_KNOWN=set(); _THUMB_CACHE={}; _MEDIA_URL_CACHE={}; _MEDIA_SECRET=None; _MEDIA_MIGRATING=False; _MEDIA_MIG_LAST=0
FILE_PREFIX="onda-file:"
_FILE_KEY_RE=re.compile(r"^files/[a-f0-9]{32}\.([a-z0-9]{2,5})$")
VIDEO_MAX_RAW=2400000  # el POST admite 3,5 MB; en base64 eso deja ~2,4 MB crudos
ATTACH_MAX_RAW=2400000
REACTION_TYPES=("like","love","laugh","wow","sad","angry")
LIVE_EMOJIS=("❤️","❤","😂","😮","😢","😡","👍","🔥","👏")
LIVE_MAX_VIEWERS=8  # v18 mesh: anfitrión sube vídeo a cada espectador; límite claro
MSG_REACTION_EMOJIS=("❤️","😂","😮","😢","😡","👍","🔥","👏")
# Escribiendo… en memoria (5 s) y throttle de last_seen en DB.
TYPING_DM={}; TYPING_ROOM={}; TYPING_LOCK=threading.Lock(); LAST_SEEN_WRITE={}
def typing_dm(frm,to):
 with TYPING_LOCK: TYPING_DM[(frm,to)]=time.time()+5
def peer_typing(frm,to):
 with TYPING_LOCK: return TYPING_DM.get((frm,to),0)>time.time()
def typing_room(room,uid):
 with TYPING_LOCK: TYPING_ROOM.setdefault(room,{})[uid]=time.time()+5
def room_typing(room,exclude,blocked):
 now=time.time()
 with TYPING_LOCK:
  users=[uid for uid,exp in TYPING_ROOM.get(room,{}).items() if exp>now and uid!=exclude and uid not in blocked]
 return users
CALL_LOCK=threading.Lock(); CALLS={}; CALL_EVENTS={}
LIVE_LOCK=threading.Lock(); LIVES={}
def canon_kind(kind): return "post" if kind=="video" else kind
def clean_kind(v):
 if v not in ("post","photo","video"): raise ValueError("Tipo no válido (post, photo o video)")
 return v
def int_id(v,msg="Identificador no válido"):
 if isinstance(v,bool): raise ValueError(msg)
 try: n=int(v)
 except Exception: raise ValueError(msg)
 if n<=0: raise ValueError(msg)
 return n
def clean_text(v,maxlen,required=False,label="Texto"):
 if v is None: v=""
 if not isinstance(v,str): raise ValueError(f"{label} no válido")
 v=v.strip()
 if len(v)>maxlen: raise ValueError(f"{label} demasiado largo (máximo {maxlen} caracteres)")
 if required and not v: raise ValueError(f"Escribe {label.lower()}")
 return v
def clean_payload(v,maxchars,label):
 if v is None or v=="": raise ValueError(f"Falta {label}")
 if not isinstance(v,(dict,str,list)): raise ValueError(f"{label} no válido")
 if len(json.dumps(v))>maxchars: raise ValueError(f"{label} demasiado grande")
 return v
def _call_cleanup(now):
 # Llamadas: caducan a los 2 min sin actividad; las terminadas se guardan 60 s
 # para poder consultar callState y entregar el evento end por callPoll.
 for cid in list(CALLS):
  call=CALLS[cid]
  if call["state"]!="ended" and now-call["lastActivity"]>120:
   call["state"]="ended"; call["endedAt"]=now; call["endReason"]="timeout"
   for uid in (call["caller"],call["callee"]): _call_push(uid,{"type":"end","call":cid,"from":None,"reason":"timeout"})
  if call["state"]=="ended" and now-call.get("endedAt",now)>60: del CALLS[cid]
 for uid in list(CALL_EVENTS):
  CALL_EVENTS[uid]=[e for e in CALL_EVENTS[uid] if now-e.get("_exp",now)<120]
  if not CALL_EVENTS[uid]: del CALL_EVENTS[uid]
def _call_push(uid,event):
 e=dict(event); e["ts"]=int(time.time()*1000); e["_exp"]=time.time()
 CALL_EVENTS.setdefault(uid,[]).append(e)
 try: bump_event(f"call:{uid}")
 except Exception: pass
def _live_cleanup(now):
 # Directos: si el anfitrión no da señales en 5 min se cierran; los cerrados
 # se conservan 5 min para liveState/livePoll finales.
 for lid in list(LIVES):
  lv=LIVES[lid]
  if lv["active"] and now-lv["hostSeen"]>300:
   lv["active"]=False; lv["endedAt"]=now; lv["endReason"]="timeout"
   for uid in list(lv["viewers"])+[lv["host"]]: _live_push(lv,uid,{"type":"end","live":lid,"reason":"timeout"})
  if lv["active"]:
   for uid in list(lv["viewers"]):
    if now-lv["viewers"][uid].get("seen",now)>45:
     del lv["viewers"][uid]; lv.get("speakers",set()).discard(uid); lv.get("speakRequests",{}).pop(uid,None)
     _live_push(lv,lv["host"],{"type":"viewer-left","live":lid,"from":uid})
  if not lv["active"] and now-lv.get("endedAt",now)>300: del LIVES[lid]
def _live_push(lv,uid,event):
 e=dict(event); e["ts"]=int(time.time()*1000)
 lv["events"].setdefault(uid,[]).append(e)
def live_public(lv,since=None):
 comments=[x for x in lv["comments"] if since is None or x["seq"]>since]
 reactions=[x for x in lv["reactions"] if since is None or x["seq"]>since]
 return {"id":lv["id"],"code":lv["id"],"live":lv["id"],"title":lv["title"],"host":lv["host"],
  "hostName":lv["hostName"],"hostPhoto":lv["hostPhoto"],"active":lv["active"],
  "created":lv["createdMs"],"viewers":[dict(v) for v in lv["viewers"].values()],
  "viewerCount":len(lv["viewers"]),"maxViewers":LIVE_MAX_VIEWERS,
  "speakers":sorted(lv.get("speakers",[])),
  "speakRequests":[dict(v) for v in lv.get("speakRequests",{}).values()],
  "comments":comments,"reactions":reactions,"seq":lv["seq"],
  "endReason":lv.get("endReason","")}
# v9 velocidad: bus de eventos en memoria para long-polling (Render free = 1 instancia).
# chatSend/sendMsg despiertan al instante a quien espera en esa sala/conversación,
# en vez de sondear cada 3 s (chat) o nunca (privados, como en v8).
_EV_COND=threading.Condition(); _EV_SEQ={}
def bump_event(key):
 with _EV_COND:
  _EV_SEQ[key]=_EV_SEQ.get(key,0)+1; _EV_COND.notify_all()
def wait_event(key,timeout=20):
 with _EV_COND:
  seq=_EV_SEQ.get(key,0); _EV_COND.wait(timeout=timeout)
  return _EV_SEQ.get(key,0)!=seq
def dm_key(a,b): return f"dm:{min(a,b)}:{max(a,b)}"
# Presencia en memoria: antes cada sondeo escribía en DB y leía online+conteos.
PRESENCE={}; PRESENCE_LOCK=threading.Lock()
def presence_touch(uid,room,info=None):
 with PRESENCE_LOCK:
  cur=PRESENCE.get(uid,{})
  if info: cur.update(info)
  cur.update(room=room,ts=int(time.time()*1000)); PRESENCE[uid]=cur
def presence_online(now):
 with PRESENCE_LOCK:
  return [dict(v,id=k) for k,v in PRESENCE.items() if now-v.get("ts",0)<45000]
def _s3_sign(method,key,body=b"",content_type=""):
 # Firma AWS SigV4 con stdlib (sin boto3): vale para R2, B2 y MinIO.
 now=datetime.now(timezone.utc); amzdate=now.strftime("%Y%m%dT%H%M%SZ"); datestamp=now.strftime("%Y%m%d")
 host=urlparse(S3_ENDPOINT).netloc
 uri="/"+S3_BUCKET+"/"+quote(key,safe="/")
 payload_hash=hashlib.sha256(body).hexdigest()
 headers={"host":host,"x-amz-content-sha256":payload_hash,"x-amz-date":amzdate}
 if content_type: headers["content-type"]=content_type
 signed=";".join(sorted(headers))
 canonical="\n".join([method,uri,"","".join(f"{k}:{headers[k]}\n" for k in sorted(headers)),signed,payload_hash])
 scope=f"{datestamp}/{S3_REGION}/s3/aws4_request"
 to_sign="\n".join(["AWS4-HMAC-SHA256",amzdate,scope,hashlib.sha256(canonical.encode()).hexdigest()])
 def _hmac(k,m): return hmac.new(k,m.encode(),hashlib.sha256).digest()
 k=_hmac(("AWS4"+S3_SECRET_KEY).encode(),datestamp); k=_hmac(k,S3_REGION); k=_hmac(k,"s3"); k=_hmac(k,"aws4_request")
 sig=hmac.new(k,to_sign.encode(),hashlib.sha256).hexdigest()
 headers["Authorization"]=f"AWS4-HMAC-SHA256 Credential={S3_ACCESS_KEY}/{scope}, SignedHeaders={signed}, Signature={sig}"
 return S3_ENDPOINT+uri,headers
def s3_put(key,body,content_type="image/jpeg"):
 url,headers=_s3_sign("PUT",key,body,content_type)
 req=urllib.request.Request(url,data=body,headers=headers,method="PUT")
 try:
  with urllib.request.urlopen(req,timeout=30) as r:
   if r.status not in (200,201,204): raise ValueError("El almacén rechazó la subida")
 except ValueError: raise
 except Exception: raise ValueError("No se pudo subir el archivo al almacén. Inténtalo otra vez")
def s3_get(key):
 url,headers=_s3_sign("GET",key)
 req=urllib.request.Request(url,headers=headers,method="GET")
 with urllib.request.urlopen(req,timeout=30) as r: return r.read()
def s3_delete(key):
 try:
  url,headers=_s3_sign("DELETE",key)
  req=urllib.request.Request(url,headers=headers,method="DELETE")
  with urllib.request.urlopen(req,timeout=15) as r: r.read()
 except Exception: pass  # borrado best-effort: la fila ya se borró de la DB
def _media_secret():
 global _MEDIA_SECRET
 if _MEDIA_SECRET: return _MEDIA_SECRET
 env=os.environ.get("MEDIA_SECRET","").strip()
 if env: _MEDIA_SECRET=env.encode(); return _MEDIA_SECRET
 if DATABASE_URL: _MEDIA_SECRET=hashlib.sha256(("monstruito-media:"+DATABASE_URL).encode()).digest(); return _MEDIA_SECRET
 try:
  c=db(); r=c.execute("SELECT v FROM meta WHERE k='media_secret'").fetchone()
  if not r:
   v=secrets.token_hex(32); c.execute("INSERT OR IGNORE INTO meta(k,v) VALUES('media_secret',?)",(v,)); c.commit()
   r=c.execute("SELECT v FROM meta WHERE k='media_secret'").fetchone()
  c.close(); _MEDIA_SECRET=str(r[0]).encode()
 except Exception:
  _MEDIA_SECRET=b"monstruito-local-media"
 return _MEDIA_SECRET
def _media_url(h,base):
 exp=(int(time.time())+365*86400)//86400*86400
 key=(h,base,exp); hit=_MEDIA_URL_CACHE.get(key)
 if hit: return hit
 sig=hmac.new(_media_secret(),f"{h}.{exp}".encode(),hashlib.sha256).hexdigest()[:32]
 url=f"{base}/media/{h}?exp={exp}&sig={sig}"
 if len(_MEDIA_URL_CACHE)>10000: _MEDIA_URL_CACHE.clear()
 _MEDIA_URL_CACHE[key]=url; return url
def _store_blob(c,raw,mime):
 h=hashlib.sha256(raw).hexdigest()
 if h not in _MEDIA_KNOWN:
  own=c is None
  if own: c=db()
  try:
   c.execute("INSERT OR IGNORE INTO media_blobs(hash,mime,data,size,ts) VALUES(?,?,?,?,?)",
    (h,mime,raw,len(raw),int(time.time()*1000)))
   if own: c.commit()
  finally:
   if own: c.close()
  _MEDIA_KNOWN.add(h)
 return MEDIA_PREFIX+h
def _register_data_uri(stored):
 # v19: un data URI antiguo no viaja más en el JSON. Se registra una vez
 # como blob y se devuelve URL cacheable; la migración en segundo plano
 # reescribe la fila a marcador para que la DB tampoco lo seleccione.
 m=re.match(r"^data:([^;,]+)(?:;[^,]*)?;base64,(.+)$",stored,re.S)
 if not m: return stored
 raw=base64.b64decode(m.group(2),validate=True)
 marker=_store_blob(None,raw,m.group(1).strip().lower())
 _schedule_media_migration()
 return marker
_MEDIA_COLS=(("users","photo"),("users","cover"),("posts","photo"),("posts","video"),("posts","thumb"),
 ("photos","photo"),("stories","photo"),("stories","video"),("stories","thumb"),
 ("onda_groups","photo"),("msgs","attach_data"),("chat_msgs","attach_data"))
def _schedule_media_migration(delay=5):
 global _MEDIA_MIGRATING,_MEDIA_MIG_LAST
 now=time.time()
 if _MEDIA_MIGRATING: return
 _MEDIA_MIGRATING=True; _MEDIA_MIG_LAST=now
 def _run():
  time.sleep(delay); _migrate_media()
 threading.Thread(target=_run,daemon=True).start()
def _migrate_media():
 global _MEDIA_MIGRATING
 try:
  cache={}
  for tbl,col in _MEDIA_COLS:
   while True:
    c=db()
    try:
     rows=c.execute(f"SELECT id,{col} FROM {tbl} WHERE {col} LIKE 'data:%' LIMIT 50").fetchall()
     if not rows: break
     for r in rows:
      val=r[1]
      if not isinstance(val,str) or not val.startswith("data:"): continue
      key=(len(val),hashlib.sha256(val.encode()).hexdigest())
      marker=cache.get(key)
      if not marker:
       m=re.match(r"^data:([^;,]+)(?:;[^,]*)?;base64,(.+)$",val,re.S)
       if not m: continue
       try: raw=base64.b64decode(m.group(2),validate=True)
       except Exception: continue
       marker=_store_blob(c,raw,m.group(1).strip().lower()); cache[key]=marker
      c.execute(f"UPDATE {tbl} SET {col}=? WHERE id=?",(marker,r[0]))
     c.commit()  # v19: lotes cortos, no bloquear peticiones
    finally: c.close()
    time.sleep(0.05)
 except Exception as e:
  print("migración media v19:",e,flush=True)
 finally:
  _MEDIA_MIGRATING=False
def photo_url(stored,base):
 # Marcadores internos -> URL visible cacheable. Un data URI grande antiguo
 # se convierte a blob/URL; nunca se devuelve dentro de listas JSON.
 if isinstance(stored,str) and stored.startswith(MEDIA_PREFIX):
  h=stored[len(MEDIA_PREFIX):]
  return _media_url(h,base) if _MEDIA_RE.match(h) else ""
 if isinstance(stored,str) and stored.startswith("data:") and len(stored)>2048:
  try: return photo_url(_register_data_uri(stored),base)
  except Exception as e:
   print("media v19 no registrada:",e,flush=True); return ""
 if isinstance(stored,str) and stored.startswith(PHOTO_PREFIX):
  key=stored[len(PHOTO_PREFIX):]
  if S3_PUBLIC_BASE: return S3_PUBLIC_BASE+"/"+key
  return base+"/photo/"+key
 if isinstance(stored,str) and stored.startswith(VIDEO_PREFIX):
  key=stored[len(VIDEO_PREFIX):]
  if S3_PUBLIC_BASE: return S3_PUBLIC_BASE+"/"+key
  return base+"/video/"+key
 if isinstance(stored,str) and stored.startswith(FILE_PREFIX):
  key=stored[len(FILE_PREFIX):]
  if S3_PUBLIC_BASE: return S3_PUBLIC_BASE+"/"+key
  return base+"/file/"+key
 return stored
def resolve_photos(obj,base):
 if isinstance(obj,str): return photo_url(obj,base)
 if isinstance(obj,list): return [resolve_photos(x,base) for x in obj]
 if isinstance(obj,dict): return {k:resolve_photos(v,base) for k,v in obj.items()}
 return obj
COUNTRIES={"ES":"España","MX":"México","AR":"Argentina","CO":"Colombia","CL":"Chile","PE":"Perú","VE":"Venezuela","EC":"Ecuador","BO":"Bolivia","PY":"Paraguay","UY":"Uruguay","GT":"Guatemala","CU":"Cuba","DO":"República Dominicana","HN":"Honduras","NI":"Nicaragua","SV":"El Salvador","CR":"Costa Rica","PA":"Panamá","PR":"Puerto Rico","US":"Estados Unidos","BR":"Brasil","OT":"Otro país"}
ROOMS={"internacional":"🌍 Internacional","espana":"🇪🇸 España","mexico":"🇲🇽 México","argentina":"🇦🇷 Argentina","colombia":"🇨🇴 Colombia","chile":"🇨🇱 Chile","peru":"🇵🇪 Perú","venezuela":"🇻🇪 Venezuela","ecuador":"🇪🇨 Ecuador","bolivia":"🇧🇴 Bolivia","paraguay":"🇵🇾 Paraguay","uruguay":"🇺🇾 Uruguay","guatemala":"🇬🇹 Guatemala","cuba":"🇨🇺 Cuba","dominicana":"🇩🇴 República Dominicana","honduras":"🇭🇳 Honduras","nicaragua":"🇳🇮 Nicaragua","salvador":"🇸🇻 El Salvador","costarica":"🇨🇷 Costa Rica","panama":"🇵🇦 Panamá","puertorico":"🇵🇷 Puerto Rico","usa":"🇺🇸 Estados Unidos","brasil":"🇧🇷 Brasil","resto":"🌐 Resto del mundo"}

# ---- Juego multijugador: Arena de Estrellas (estado en memoria, validado en servidor) ----
GAME_LOCK=threading.Lock(); GAME_ROOMS={}
GAME_W,GAME_H=1000,600
def game_cleanup(now):
 for code in list(GAME_ROOMS):
  r=GAME_ROOMS[code]
  if now-r["created"]>1800 or (r["status"]=="finished" and now-r.get("finishedAt",now)>300): del GAME_ROOMS[code]
def game_spawn(r,golden=False):
 return {"id":secrets.token_hex(4),"x":random.randint(50,GAME_W-50),"y":random.randint(50,GAME_H-50),"golden":golden,"pts":30 if golden else 10}
def game_new_room(host,private=True,duration=90):
 now=time.time(); game_cleanup(now)
 for _ in range(50):
  code="".join(secrets.choice("ABCDEFGHJKMNPQRSTUVWXYZ23456789") for _ in range(6))
  if code not in GAME_ROOMS: break
 r={"code":code,"host":host,"private":bool(private),"status":"lobby","duration":max(30,min(180,int(duration or 90))),
    "created":now,"startsAt":0,"endsAt":0,"finishedAt":0,"players":{},"stars":[],"mines":[],"emotes":[],"winner":None}
 GAME_ROOMS[code]=r; return r
def game_add_player(c,r,uid):
 u=c.execute("SELECT id,name,photo,country FROM users WHERE id=?",(uid,)).fetchone()
 if not u: raise ValueError("Usuario no encontrado")
 if uid not in r["players"]:
  if len(r["players"])>=8: raise ValueError("La sala está llena (máximo 8)")
  if r["status"]=="finished": raise ValueError("Esa partida ya terminó, crea otra sala")
  i=len(r["players"])
  r["players"][uid]={"uid":uid,"name":u["name"],"photo":u["photo"] or "","country":u["country"] or "OT",
   "x":150+(i%4)*230,"y":150+(i//4)*280,"dir":0,"score":0,"stunUntil":0,"lastMove":time.time(),"lastShot":0,"seen":time.time(),"color":i}
 else:
  r["players"][uid]["name"]=u["name"]; r["players"][uid]["photo"]=u["photo"] or ""; r["players"][uid]["seen"]=time.time()
 return r["players"][uid]
def game_finish(r):
 r["status"]="finished"; r["finishedAt"]=time.time()
 ps=sorted(r["players"].values(),key=lambda x:-x["score"])
 r["winner"]={"uid":ps[0]["uid"],"name":ps[0]["name"],"score":ps[0]["score"]} if ps else None
def game_tick(r):
 now=time.time()
 if r["status"]=="playing" and now>=r["endsAt"]: game_finish(r)
 # jugadores desconectados en lobby >2 min fuera (el anfitrión pasa al siguiente)
 if r["status"]=="lobby":
  gone=[uid for uid,pl in r["players"].items() if now-pl["seen"]>120]
  for uid in gone: del r["players"][uid]
  if gone and r["players"] and r["host"] not in r["players"]: r["host"]=next(iter(r["players"]))
def game_state(r,me,known_photos=None):
 game_tick(r); now=time.time(); known=set(known_photos or [])
 players=[]
 for pl in sorted(r["players"].values(),key=lambda x:-x["score"]):
  q={k:pl[k] for k in ("uid","name","country","x","y","dir","score","color")}
  q["stunned"]=now<pl["stunUntil"]; q["online"]=now-pl["seen"]<15
  if pl["uid"] not in known: q["photo"]=pl["photo"]
  players.append(q)
 return {"code":r["code"],"private":r["private"],"status":r["status"],"host":r["host"],"duration":r["duration"],
  "secondsLeft":max(0,round(r["endsAt"]-now)) if r["status"]=="playing" else r["duration"],
  "players":players,"stars":r["stars"],"mines":r["mines"],"emotes":r["emotes"][-12:],"winner":r["winner"],"me":me,"serverTime":now}
def game_room(code):
 code=str(code or "").strip().upper()[:10]; r=GAME_ROOMS.get(code)
 if not r: raise ValueError("Sala no encontrada. Revisa el código")
 return r


# ---- Oleada Zombi: cooperativo original, servidor valida estado/puntos ----
ZOMBIE_LOCK=threading.Lock(); ZOMBIE_ROOMS={}
ZOMBIE_EMOTES=("🧟 ¡Ahí vienen!","🔫 ¡Cúbreme!","❤️ ¡Ayuda!","💪 ¡Vamos equipo!","😱 ¡Socorro!","🎉 ¡Oleada superada!")
def zombie_cleanup(now):
 for code in list(ZOMBIE_ROOMS):
  r=ZOMBIE_ROOMS[code]
  if now-r["created"]>3600 or (r["status"]=="finished" and now-r.get("finishedAt",now)>600): del ZOMBIE_ROOMS[code]
def zombie_new_room(host,private=True):
 now=time.time(); zombie_cleanup(now)
 for _ in range(50):
  code="".join(secrets.choice("ABCDEFGHJKMNPQRSTUVWXYZ23456789") for _ in range(6))
  if code not in ZOMBIE_ROOMS: break
 r={"code":code,"host":host,"private":bool(private),"status":"lobby","created":now,"wave":0,
    "players":{},"zombies":[],"emotes":[],"teamScore":0,"finishedAt":0,"lastTick":now}
 ZOMBIE_ROOMS[code]=r; return r
def zombie_add(c,r,uid):
 u=c.execute("SELECT id,name,photo,country FROM users WHERE id=?",(uid,)).fetchone()
 if not u: raise ValueError("Usuario no encontrado")
 if uid not in r["players"]:
  if len(r["players"])>=6: raise ValueError("Sala llena (máximo 6)")
  if r["status"]=="finished": raise ValueError("Partida terminada, crea otra sala")
  i=len(r["players"])
  r["players"][uid]={"uid":uid,"name":u["name"],"photo":u["photo"] or "","country":u["country"] or "OT",
   "x":200+i*120,"y":300,"dir":0,"hp":100,"score":0,"kills":0,"down":False,"seen":time.time(),"lastShot":0,"color":i}
 else:
  r["players"][uid]["seen"]=time.time(); r["players"][uid]["name"]=u["name"]
 return r["players"][uid]
def zombie_spawn_wave(r):
 r["wave"]+=1; n=4+r["wave"]*3
 r["zombies"]=[{"id":secrets.token_hex(4),"x":random.choice([40,GAME_W-40]),"y":random.randint(40,GAME_H-40),
  "hp":30+r["wave"]*10,"maxHp":30+r["wave"]*10,"speed":28+r["wave"]*4,"kind":"bruto" if i%7==6 else "zombi"} for i in range(n)]
 for pl in r["players"].values():
  if not pl["down"]: pl["hp"]=min(100,pl["hp"]+25)
def zombie_tick(r):
 now=time.time(); dt=min(1.0,max(0,now-r["lastTick"])); r["lastTick"]=now
 if r["status"]!="playing": return
 alive=[pl for pl in r["players"].values() if not pl["down"]]
 if not alive:
  r["status"]="finished"; r["finishedAt"]=now; return
 for z in r["zombies"]:
  target=min(alive,key=lambda pl:(pl["x"]-z["x"])**2+(pl["y"]-z["y"])**2)
  dx,dy=target["x"]-z["x"],target["y"]-z["y"]; dist=max(1,(dx*dx+dy*dy)**.5)
  if dist>34:
   z["x"]+=dx/dist*z["speed"]*dt; z["y"]+=dy/dist*z["speed"]*dt
  else:
   target["hp"]-=8*dt
   if target["hp"]<=0: target["hp"]=0; target["down"]=True
 if not r["zombies"]:
  if r["wave"]>=10:
   r["status"]="finished"; r["finishedAt"]=now; r["won"]=True
  else: zombie_spawn_wave(r)
def zombie_state(r,me):
 zombie_tick(r); now=time.time()
 return {"code":r["code"],"private":r["private"],"status":r["status"],"host":r["host"],"wave":r["wave"],
  "teamScore":r["teamScore"],"won":bool(r.get("won")),"me":me,
  "players":[{k:pl[k] for k in ("uid","name","photo","country","x","y","dir","hp","score","kills","down","color")} for pl in r["players"].values()],
  "zombies":r["zombies"],"emotes":r["emotes"][-12:]}
def zombie_room(code):
 code=str(code or "").strip().upper()[:10]; r=ZOMBIE_ROOMS.get(code)
 if not r: raise ValueError("Sala zombi no encontrada. Revisa el código")
 return r


# ---- Monstruito Cartas: juego de cartas de colores original (tipo Uno) ----
# Diseño y nombre propios; reglas genéricas de colores/números/acciones.
CARTAS_LOCK=threading.Lock(); CARTAS_ROOMS={}
CARTAS_COLORS=("rojo","amarillo","verde","azul")
def cartas_deck():
 deck=[]
 for col in CARTAS_COLORS:
  deck.append({"c":col,"v":"0"})
  for n in range(1,10): deck += [{"c":col,"v":str(n)}]*2
  for act in ("salta","cambia","mas2"): deck += [{"c":col,"v":act}]*2
 deck += [{"c":"comodin","v":"comodin"}]*4
 deck += [{"c":"comodin","v":"mas4"}]*4
 random.shuffle(deck); return deck
def cartas_cleanup(now):
 for code in list(CARTAS_ROOMS):
  r=CARTAS_ROOMS[code]
  if now-r["created"]>7200 or (not r["players"] and now-r["created"]>300): del CARTAS_ROOMS[code]
def cartas_new_room(host,private=True):
 now=time.time(); cartas_cleanup(now)
 for _ in range(50):
  code="".join(secrets.choice("ABCDEFGHJKMNPQRSTUVWXYZ23456789") for _ in range(6))
  if code not in CARTAS_ROOMS: break
 r={"code":code,"host":host,"private":bool(private),"status":"lobby","created":now,"players":{},
    "order":[],"deck":[],"discard":[],"color":"","turn":None,"dir":1,"winner":None,
    "log":[],"chat":[],"chatSeq":0,"botSeq":0,"drawn":None,"nextBotAt":0}
 CARTAS_ROOMS[code]=r; return r
def cartas_room(code):
 code=str(code or "").strip().upper()[:10]; r=CARTAS_ROOMS.get(code)
 if not r: raise ValueError("Sala no encontrada. Revisa el código")
 return r
def cartas_log(r,text):
 r["log"].append(text); r["log"]=r["log"][-8:]
def cartas_seat(c,r,uid):
 if uid in r["players"]: return r["players"][uid]
 if len(r["players"])>=4: raise ValueError("La sala está llena (máximo 4 jugadores)")
 if r["status"]=="playing": raise ValueError("La partida ya ha empezado. Espera a que termine o crea otra sala")
 u=c.execute("SELECT id,name,photo,country FROM users WHERE id=?",(uid,)).fetchone()
 if not u: raise ValueError("Usuario no encontrado")
 p={"uid":uid,"name":u["name"],"photo":u["photo"] or "","country":u["country"] or "OT",
    "bot":False,"hand":[],"saidUno":False,"seen":time.time()}
 r["players"][uid]=p; r["order"].append(uid)
 cartas_log(r,f"{p['name']} entra en la sala")
 return p
def cartas_add_bot(r):
 if len(r["players"])>=4: raise ValueError("La sala está llena (máximo 4 jugadores)")
 if r["status"]=="playing": raise ValueError("Añade bots antes de empezar la partida")
 r["botSeq"]+=1; buid=-1000-r["botSeq"]
 names=["Bot Monstruito","Bot Estrella","Bot Burbuja"]
 p={"uid":buid,"name":"🤖 "+names[(r["botSeq"]-1)%len(names)],"photo":"","country":"OT",
    "bot":True,"hand":[],"saidUno":False,"seen":time.time()}
 r["players"][buid]=p; r["order"].append(buid)
 cartas_log(r,f"{p['name']} entra (bot de práctica)")
 return p
def cartas_top(r): return r["discard"][-1] if r["discard"] else None
def cartas_playable(r,card):
 top=cartas_top(r)
 if not top: return True
 if card["c"]=="comodin": return True
 return card["c"]==r["color"] or card["v"]==top["v"]
def cartas_draw_cards(r,p,n):
 got=[]
 for _ in range(n):
  if not r["deck"]:
   if len(r["discard"])>1:
    keep=r["discard"][-1]; r["deck"]=r["discard"][:-1]; random.shuffle(r["deck"]); r["discard"]=[keep]
   else: break
  card=r["deck"].pop(); p["hand"].append(card); got.append(card)
 if len(p["hand"])>1: p["saidUno"]=False
 return got
def cartas_advance(r,steps=1):
 idx=r["order"].index(r["turn"])
 r["turn"]=r["order"][(idx+r["dir"]*steps)%len(r["order"])]
 r["drawn"]=None
 if r["players"][r["turn"]].get("bot"): r["nextBotAt"]=time.time()+0.9
def cartas_start(r):
 if len(r["players"])<2: raise ValueError("Hacen falta al menos 2 jugadores. Añade un bot o invita a alguien con el código")
 r["deck"]=cartas_deck(); r["discard"]=[]; r["winner"]=None; r["dir"]=1; r["drawn"]=None
 for uid in r["order"]:
  p=r["players"][uid]; p["hand"]=[]; p["saidUno"]=False
  for _ in range(7): p["hand"].append(r["deck"].pop())
 # Primera carta: un número, para empezar claro.
 for i,card in enumerate(r["deck"]):
  if card["v"].isdigit():
   r["discard"].append(r["deck"].pop(i)); break
 r["color"]=r["discard"][-1]["c"]; r["status"]="playing"; r["turn"]=r["order"][0]
 cartas_log(r,"¡Empieza la partida! Cada jugador tiene 7 cartas")
 if r["players"][r["turn"]].get("bot"): r["nextBotAt"]=time.time()+0.9
def cartas_play(r,uid,index,color=None):
 if r["status"]!="playing": raise ValueError("La partida no está en curso")
 if r["turn"]!=uid: raise ValueError("No es tu turno")
 p=r["players"][uid]
 if not isinstance(index,int) or index<0 or index>=len(p["hand"]): raise ValueError("Esa carta no está en tu mano")
 if r["drawn"] is not None and index!=r["drawn"]:
  raise ValueError("Acabas de robar: juega la carta robada o pulsa Pasar")
 card=p["hand"][index]
 if not cartas_playable(r,card):
  raise ValueError("Esa carta no encaja: tiene que ser del color en juego, del mismo número/acción o un comodín")
 if card["c"]=="comodin":
  if color not in CARTAS_COLORS: raise ValueError("Elige el color del comodín")
 p["hand"].pop(index); r["discard"].append(card)
 r["color"]=color if card["c"]=="comodin" else card["c"]
 r["drawn"]=None
 label={"salta":"salta turno","cambia":"cambia el sentido","mas2":"+2","comodin":"comodín","mas4":"+4"}.get(card["v"],card["v"])
 cartas_log(r,f"{p['name']} juega {label} ({r['color']})")
 if len(p["hand"])==1 and not p["saidUno"]:
  cartas_draw_cards(r,p,2)
  cartas_log(r,f"{p['name']} no dijo ¡Uno! y roba 2 cartas")
 if not p["hand"]:
  r["status"]="finished"; r["winner"]=uid; r["turn"]=None
  cartas_log(r,f"🏆 {p['name']} se queda sin cartas y gana")
  return
 if card["v"]=="salta":
  cartas_advance(r,2)
 elif card["v"]=="cambia":
  r["dir"]*=-1
  cartas_advance(r,2 if len(r["order"])==2 else 1)
 elif card["v"] in ("mas2","mas4"):
  idx=r["order"].index(uid)
  victim=r["players"][r["order"][(idx+r["dir"])%len(r["order"])]]
  n=2 if card["v"]=="mas2" else 4
  cartas_draw_cards(r,victim,n)
  cartas_log(r,f"{victim['name']} roba {n} y pierde el turno")
  cartas_advance(r,2)
 else:
  cartas_advance(r,1)
def cartas_draw(r,uid):
 if r["status"]!="playing": raise ValueError("La partida no está en curso")
 if r["turn"]!=uid: raise ValueError("No es tu turno")
 if r["drawn"] is not None: raise ValueError("Ya has robado: juega la carta robada o pulsa Pasar")
 p=r["players"][uid]
 got=cartas_draw_cards(r,p,1)
 if not got: raise ValueError("No quedan cartas para robar")
 cartas_log(r,f"{p['name']} roba una carta")
 if cartas_playable(r,got[0]):
  r["drawn"]=len(p["hand"])-1
 else:
  cartas_advance(r,1)
def cartas_pass(r,uid):
 if r["status"]!="playing" or r["turn"]!=uid: raise ValueError("No es tu turno")
 if r["drawn"] is None: raise ValueError("Primero juega una carta o roba del mazo")
 cartas_log(r,f"{r['players'][uid]['name']} pasa")
 cartas_advance(r,1)
def cartas_bot_turn(r):
 # Un movimiento de bot por llamada (con pausa para que se vea).
 if r["status"]!="playing" or r["turn"] is None: return
 p=r["players"].get(r["turn"])
 if not p or not p.get("bot"): return
 if time.time()<r.get("nextBotAt",0): return
 hand=p["hand"]
 playable=[i for i,card in enumerate(hand) if cartas_playable(r,card)
           and (r["drawn"] is None or i==r["drawn"])]
 if not playable:
  if r["drawn"] is not None: cartas_pass(r,p["uid"])
  else: cartas_draw(r,p["uid"])
  return
 # Bot sencillo: prefiere acciones y números de su color mayoritario.
 def score(i):
  card=hand[i]
  return (3 if card["v"] in ("mas2","salta","cambia") else 2 if card["v"].isdigit() else 1)
 idx=max(playable,key=score)
 if len(hand)==2: p["saidUno"]=True
 color=None
 if hand[idx]["c"]=="comodin":
  counts={c:sum(1 for x in hand if x["c"]==c) for c in CARTAS_COLORS}
  color=max(counts,key=counts.get)
 cartas_play(r,p["uid"],idx,color)
def cartas_leave(r,uid):
 p=r["players"].pop(uid,None)
 if uid in r["order"]: r["order"].remove(uid)
 if p: cartas_log(r,f"{p['name']} sale de la sala")
 if r["host"]==uid and r["order"]:
  humans=[u for u in r["order"] if u>0]
  r["host"]=humans[0] if humans else r["order"][0]
 if r["status"]=="playing":
  if len(r["order"])<2:
   r["status"]="finished"; r["winner"]=r["order"][0] if r["order"] else None; r["turn"]=None
  elif r["turn"]==uid:
   r["turn"]=r["order"][0]; r["drawn"]=None
   if r["players"][r["turn"]].get("bot"): r["nextBotAt"]=time.time()+0.9
def cartas_state(r,me):
 cartas_bot_turn(r)
 players=[]
 for uid in r["order"]:
  p=r["players"][uid]
  players.append({"uid":uid,"name":p["name"],"photo":p["photo"],"country":p["country"],
   "bot":bool(p.get("bot")),"count":len(p["hand"]),"turn":r["turn"]==uid,
   "saidUno":bool(p.get("saidUno"))})
 mine=r["players"].get(me)
 return {"code":r["code"],"private":r["private"],"host":r["host"],"status":r["status"],
  "players":players,"top":cartas_top(r),"color":r["color"],"dir":r["dir"],"turn":r["turn"],
  "deckCount":len(r["deck"]),"winner":r["winner"],"log":r["log"][-8:],"chat":r["chat"][-30:],
  "myHand":list(mine["hand"]) if mine else [],"drawn":r["drawn"] if r["turn"]==me else None,
  "myTurn":r["turn"]==me and r["status"]=="playing"}


# ---- Póker online: Texas Hold'em con fichas virtuales (sin dinero real) ----
# Servidor autoritativo: baraja, reparto y apuestas viven aquí; al cliente solo
# se le envían sus cartas (las ajenas solo se revelan en el showdown si no se
# retiraron). Salas en memoria; el saldo de fichas persiste en DB (poker_chips:
# chips = banca fuera de mesa, escrow = fichas en mesa, recuperable si el
# servidor reinicia y la sala desaparece).
POKER_LOCK=threading.Lock(); POKER_TABLES={}
POKER_SB,POKER_BB=10,20
POKER_START_CHIPS=5000
POKER_REFILL=1000
POKER_REFILL_COOLDOWN=3600
POKER_TURN_SECONDS=30
POKER_EMOTES=("👋 ¡Hola!","😂 ¡Ja, ja!","🃏 ¡Buena mano!","💪 ¡Vamos!","🎉 ¡Bien jugado!","😱 ¡Uf!","🤔 Mmm…")
HAND_NAMES={8:"Escalera de color",7:"Póker",6:"Full",5:"Color",4:"Escalera",3:"Trío",2:"Doble pareja",1:"Pareja",0:"Carta alta"}
def _eval5(cards):
 ranks=sorted((r for r,s in cards),reverse=True); suits=[s for r,s in cards]
 flush=len(set(suits))==1
 uniq=sorted(set(ranks),reverse=True)
 straight_high=None
 if len(uniq)==5:
  if uniq[0]-uniq[4]==4: straight_high=uniq[0]
  elif uniq==[14,5,4,3,2]: straight_high=5
 counts={}
 for r in ranks: counts[r]=counts.get(r,0)+1
 groups=sorted(counts.items(),key=lambda kv:(kv[1],kv[0]),reverse=True)  # (rango,cantidad)
 pattern=[n for r,n in groups]; tie=[r for r,n in groups]
 if straight_high and flush: return (8,straight_high)
 if pattern==[4,1]: return (7,)+tuple(tie)
 if pattern==[3,2]: return (6,)+tuple(tie)
 if flush: return (5,)+tuple(ranks)
 if straight_high: return (4,straight_high)
 if pattern==[3,1,1]: return (3,)+tuple(tie)
 if pattern==[2,2,1]: return (2,)+tuple(tie)
 if pattern==[2,1,1,1]: return (1,)+tuple(tie)
 return (0,)+tuple(ranks)
def poker_eval(cards):
 # Mejor mano de 5 entre 7 cartas (o 5/6 si faltan comunitarias en pruebas).
 from itertools import combinations
 best=max(_eval5(list(c)) for c in combinations(cards,5))
 return best,HAND_NAMES[best[0]]
def poker_chips_row(c,uid):
 r=c.execute("SELECT chips,escrow,last_refill FROM poker_chips WHERE uid=?",(uid,)).fetchone()
 if not r:
  c.execute("INSERT INTO poker_chips(uid,chips,escrow,last_refill) VALUES(?,?,0,0)",(uid,POKER_START_CHIPS))
  return {"chips":POKER_START_CHIPS,"escrow":0,"last_refill":0}
 return {"chips":r[0],"escrow":r[1],"last_refill":r[2]}
def poker_in_table(uid):
 return any(uid in t["players"] for t in POKER_TABLES.values())
def poker_balance(c,uid):
 # Recupera fichas en mesa si la sala ya no existe (reinicio del servidor).
 row=poker_chips_row(c,uid)
 if row["escrow"]>0 and not poker_in_table(uid):
  row["chips"]+=row["escrow"]; row["escrow"]=0
  c.execute("UPDATE poker_chips SET chips=?,escrow=0 WHERE uid=?",(row["chips"],uid))
 return row
def poker_sync_escrow(c,t):
 for p in t["players"].values():
  if p["uid"]>0:  # los bots (uid negativo) no tienen banca real
   c.execute("UPDATE poker_chips SET escrow=? WHERE uid=?",(max(0,p["stack"]),p["uid"]))
def poker_cleanup(now):
 for code in list(POKER_TABLES):
  t=POKER_TABLES[code]
  if now-t["created"]>7200 or (not t["players"] and now-t["created"]>300): del POKER_TABLES[code]
def poker_new_table(host,private=True):
 now=time.time(); poker_cleanup(now)
 for _ in range(50):
  code="".join(secrets.choice("ABCDEFGHJKMNPQRSTUVWXYZ23456789") for _ in range(6))
  if code not in POKER_TABLES: break
 t={"code":code,"host":host,"private":bool(private),"status":"lobby","created":now,"players":{},
    "dealer":None,"handNo":0,"deck":[],"board":[],"stage":"lobby","currentBet":0,"minRaise":POKER_BB,
    "turn":None,"turnDeadline":0,"acted":set(),"winners":[],"log":[],"emotes":[],"showdown":False,
    "chat":[],"chatSeq":0,"voicePeers":set(),"voiceSignals":{},"chatTimes":{},"history":[],"botSeq":0}
 POKER_TABLES[code]=t; return t
def poker_table(code):
 code=str(code or "").strip().upper()[:10]; t=POKER_TABLES.get(code)
 if not t: raise ValueError("Mesa no encontrada. Revisa el código")
 return t
def poker_log(t,text):
 t["log"].append(text); t["log"]=t["log"][-8:]
def poker_seat(c,t,uid,buyin):
 u=c.execute("SELECT id,name,photo,country FROM users WHERE id=?",(uid,)).fetchone()
 if not u: raise ValueError("Usuario no encontrado")
 if uid in t["players"]:
  p=t["players"][uid]; p["name"]=u["name"]; p["photo"]=u["photo"] or ""; p["seen"]=time.time(); return p
 if len(t["players"])>=6: raise ValueError("La mesa está llena (máximo 6)")
 if t["status"]=="playing": raise ValueError("Hay una mano en curso; espera a que termine para sentarte")
 row=poker_balance(c,uid)
 try: buyin=int(buyin or 1000)
 except Exception: raise ValueError("Cantidad de fichas no válida")
 buyin=max(200,min(2000,buyin))
 if row["chips"]<buyin:
  raise ValueError(f"No tienes fichas suficientes: tienes {row['chips']}. Recarga gratis o entra con menos")
 c.execute("UPDATE poker_chips SET chips=?,escrow=? WHERE uid=?",(row["chips"]-buyin,buyin,uid))
 seat=next(i for i in range(6) if i not in [p["seat"] for p in t["players"].values()])
 p={"uid":uid,"name":u["name"],"photo":u["photo"] or "","country":u["country"] or "OT","seat":seat,
    "stack":buyin,"hole":[],"bet":0,"betHand":0,"folded":False,"allin":False,"seen":time.time(),"lastAction":""}
 t["players"][uid]=p; poker_log(t,f"{u['name']} se sienta con {buyin} fichas")
 return p
def poker_leave(c,t,uid):
 p=t["players"].get(uid)
 t.get("voicePeers",set()).discard(uid); t.get("voiceSignals",{}).pop(uid,None)
 if not p: return
 if t["status"]=="playing" and not p["folded"]:
  p["folded"]=True; p["lastAction"]="Se va (retirado)"
  poker_log(t,f"{p['name']} se levanta y se retira de la mano")
  was_turn=(t["turn"]==uid)
  # Sus apuestas ya puestas se quedan en el bote; recupera solo su pila.
  row=poker_chips_row(c,uid)
  c.execute("UPDATE poker_chips SET chips=?,escrow=0 WHERE uid=?",(row["chips"]+p["stack"],uid))
  # Se queda como espectador fantasma hasta acabar la mano para el bote lateral,
  # pero sin pila: marcamos left para no repartirle ni darle turno.
  p["stack"]=0; p["left"]=True
  if was_turn: poker_advance(c,t)
  else: poker_maybe_finish(c,t)
 else:
  row=poker_chips_row(c,uid)
  c.execute("UPDATE poker_chips SET chips=?,escrow=0 WHERE uid=?",(row["chips"]+p["stack"],uid))
  del t["players"][uid]
  poker_log(t,f"{p['name']} se levanta de la mesa")
 if t["host"]==uid:
  alive=[q["uid"] for q in t["players"].values() if not q.get("left")]
  if alive: t["host"]=alive[0]
 if not [q for q in t["players"].values() if not q.get("left")]:
  POKER_TABLES.pop(t["code"],None)
def poker_order(t):
 return sorted(t["players"].values(),key=lambda p:p["seat"])
def poker_active(t):
 return [p for p in poker_order(t) if not p["folded"] and not p.get("left")]
def poker_can_act(t):
 return [p for p in poker_active(t) if not p["allin"] and p["stack"]>0]
def poker_next_uid(t,after_uid,predicate):
 order=poker_order(t); uids=[p["uid"] for p in order]
 if after_uid not in uids: start=0
 else: start=uids.index(after_uid)+1
 for i in range(len(order)):
  p=order[(start+i)%len(order)]
  if predicate(p): return p["uid"]
 return None
def poker_put(p,amount):
 amount=max(0,min(amount,p["stack"]))
 p["stack"]-=amount; p["bet"]+=amount; p["betHand"]+=amount
 if p["stack"]==0: p["allin"]=True
 return amount
def poker_set_turn(t,uid):
 t["turn"]=uid; t["turnDeadline"]=time.time()+POKER_TURN_SECONDS if uid else 0
 t["botThinkAt"]=time.time()+1.4
def poker_start_hand(c,t):
 seated=[p for p in poker_order(t) if not p.get("left")]
 # Fuera fantasmas de la mano anterior y quien se quedó sin fichas (recupera 0).
 for p in list(t["players"].values()):
  if p.get("left"): del t["players"][p["uid"]]
 seated=[p for p in poker_order(t) if p["stack"]>0]
 if len(seated)<2: raise ValueError("Hacen falta al menos 2 jugadores con fichas para empezar")
 for p in poker_order(t):
  p["hole"]=[]; p["bet"]=0; p["betHand"]=0; p["folded"]=p["stack"]<=0; p["allin"]=False; p["lastAction"]=""
 t["deck"]=[(r,s) for s in range(4) for r in range(2,15)]
 random.shuffle(t["deck"]); t["board"]=[]; t["winners"]=[]; t["showdown"]=False
 t["handNo"]+=1; t["status"]="playing"; t["stage"]="preflop"
 # Botón: rota entre sentados con fichas.
 prev=t["dealer"]
 t["dealer"]=poker_next_uid(t,prev,lambda p:p["stack"]>0 and not p.get("left")) if prev in t["players"] else seated[0]["uid"]
 for _ in range(2):
  for p in seated: p["hole"].append(t["deck"].pop())
 if len(seated)==2:
  sb_uid=t["dealer"]; bb_uid=poker_next_uid(t,sb_uid,lambda p:p["stack"]>0)
 else:
  sb_uid=poker_next_uid(t,t["dealer"],lambda p:p["stack"]>0)
  bb_uid=poker_next_uid(t,sb_uid,lambda p:p["stack"]>0)
 t["sb"],t["bb"]=sb_uid,bb_uid
 poker_put(t["players"][sb_uid],POKER_SB); t["players"][sb_uid]["lastAction"]=f"Ciega pequeña {t['players'][sb_uid]['bet']}"
 poker_put(t["players"][bb_uid],POKER_BB); t["players"][bb_uid]["lastAction"]=f"Ciega grande {t['players'][bb_uid]['bet']}"
 t["currentBet"]=max(p["bet"] for p in seated); t["minRaise"]=POKER_BB; t["acted"]=set()
 poker_log(t,f"Mano {t['handNo']}: ciegas {POKER_SB}/{POKER_BB}")
 first=sb_uid if len(seated)==2 else poker_next_uid(t,bb_uid,lambda p:not p["folded"] and not p["allin"] and p["stack"]>0)
 poker_set_turn(t,first)
 if poker_round_done(t): poker_maybe_advance_stage(c,t)  # ciegas dejaron a todos all-in
def poker_award(c,t,by_fold=False):
 # Botes laterales según lo aportado por cada jugador en la mano.
 contribs=sorted({p["betHand"] for p in t["players"].values() if p["betHand"]>0})
 winners=[]; prev=0
 alive=[p for p in t["players"].values() if not p["folded"]]
 for level in contribs:
  layer=[p for p in t["players"].values() if p["betHand"]>=level]
  amount=(level-prev)*len(layer); prev=level
  if amount<=0: continue
  eligible=[p for p in layer if not p["folded"]]
  if not eligible:
   # Aportaciones de retirados sin nadie elegible en este nivel: al bote principal.
   eligible=alive
  if by_fold or len(eligible)==1:
   best=eligible; hand_name="gana sin enseñar cartas" if by_fold else None
  else:
   scored=[(poker_eval(p["hole"]+t["board"]),p) for p in eligible]
   top=max(s[0][0] for s in scored)
   best=[p for (score,name),p in scored if score==top]
   hand_name=[name for (score,name),p in scored if score==top][0]
  share=amount//len(best); rem=amount-share*len(best)
  for i,p in enumerate(sorted(best,key=lambda x:x["seat"])):
   gain=share+(rem if i==0 else 0); p["stack"]+=gain
   w=next((x for x in winners if x["uid"]==p["uid"]),None)
   if w: w["amount"]+=gain
   else: winners.append({"uid":p["uid"],"name":p["name"],"amount":gain,"hand":hand_name})
 t["winners"]=winners; t["status"]="showdown"; t["stage"]="showdown"; t["showdown"]=not by_fold
 t.setdefault("history",[]).append({"handNo":t["handNo"],"board":[poker_card_json(x) for x in t["board"]],
  "winners":winners,"pot":sum(w["amount"] for w in winners),"ts":int(time.time()*1000)})
 t["history"]=t["history"][-20:]
 poker_set_turn(t,None)
 for w in winners:
  poker_log(t,f"🏆 {w['name']} gana {w['amount']} fichas"+(f" con {w['hand']}" if w.get("hand") else ""))
 poker_sync_escrow(c,t)
def poker_maybe_finish(c,t):
 if t["status"]!="playing": return False
 alive=poker_active(t)
 if len(alive)<=1:
  poker_award(c,t,by_fold=True); return True
 return False
def poker_round_done(t):
 can=poker_can_act(t)
 if not can: return True
 return all(p["uid"] in t["acted"] and p["bet"]==t["currentBet"] for p in can)
def poker_maybe_advance_stage(c,t):
 # Avanza calles mientras nadie pueda apostar (todos all-in o igualados).
 while t["status"]=="playing":
  if poker_maybe_finish(c,t): return
  if not poker_round_done(t):
   # Dar turno a quien falte por actuar/igualar.
   nxt=poker_next_uid(t,t["turn"] if t["turn"] in t["players"] else t["dealer"],
     lambda p:not p["folded"] and not p.get("left") and not p["allin"] and p["stack"]>0 and (p["uid"] not in t["acted"] or p["bet"]<t["currentBet"]))
   poker_set_turn(t,nxt); return
  # Fin de ronda: siguiente calle o showdown.
  for p in t["players"].values(): p["bet"]=0
  t["currentBet"]=0; t["minRaise"]=POKER_BB; t["acted"]=set()
  if t["stage"]=="preflop":
   t["stage"]="flop"; t["board"]=[t["deck"].pop() for _ in range(3)]; poker_log(t,"Flop")
  elif t["stage"]=="flop":
   t["stage"]="turn"; t["board"].append(t["deck"].pop()); poker_log(t,"Turn")
  elif t["stage"]=="turn":
   t["stage"]="river"; t["board"].append(t["deck"].pop()); poker_log(t,"River")
  else:
   poker_award(c,t,by_fold=False); return
  if not poker_can_act(t) or len(poker_can_act(t))==1 and all(p["allin"] for p in poker_active(t) if p not in poker_can_act(t)):
   continue  # nadie puede apostar más: seguir repartiendo hasta showdown
  first=poker_next_uid(t,t["dealer"],lambda p:not p["folded"] and not p.get("left") and not p["allin"] and p["stack"]>0)
  poker_set_turn(t,first); return
def poker_advance(c,t):
 if poker_maybe_finish(c,t): return
 poker_maybe_advance_stage(c,t)
def poker_bot_act(c,t):
 p=t["players"].get(t["turn"])
 if not p or p["uid"]>=0: return
 to_call=t["currentBet"]-p["bet"]
 # Fuerza simple: pareja en mano o carta alta = sigue; si no, a veces se retira.
 ranks=[x[0] for x in p["hole"]]; strong=(len(set(ranks))<len(ranks) or max(ranks or [0])>=12)
 r=random.random()
 try:
  if to_call<=0:
   if strong and r<0.35 and p["stack"]>40:
    poker_act(c,t,p["uid"],"raise",min(p["bet"]+p["stack"],t["currentBet"]+40))
   else: poker_act(c,t,p["uid"],"check",None)
  elif strong or to_call<=40 or r<0.45:
   poker_act(c,t,p["uid"],"call",None)
  else:
   poker_act(c,t,p["uid"],"fold",None)
 except Exception:
  try: poker_act(c,t,p["uid"],"fold",None)
  except Exception: pass
def poker_tick(c,t):
 now=time.time()
 for p in t["players"].values():
  if p["uid"]<0: p["seen"]=now
 if t["status"]=="playing" and t["turn"] and t["turn"]<0 and now>t.get("botThinkAt",0):
  poker_bot_act(c,t); return
 if t["status"]=="playing" and t["turn"] and now>t["turnDeadline"]:
  p=t["players"].get(t["turn"])
  if p and not p["folded"]:
   if p["bet"]>=t["currentBet"]:
    p["lastAction"]="Pasa (tiempo)"; t["acted"].add(p["uid"]); poker_log(t,f"{p['name']} pasa por tiempo")
   else:
    p["folded"]=True; p["lastAction"]="Retirado (tiempo)"; poker_log(t,f"{p['name']} se retira por tiempo")
   poker_advance(c,t)
 if t["status"] in ("lobby","showdown"):
  for p in list(t["players"].values()):
   if now-p["seen"]>180 and not p.get("left"):
    poker_leave(c,t,p["uid"])
def poker_act(c,t,uid,move,amount):
 if t["status"]!="playing": raise ValueError("No hay mano en curso")
 if t["turn"]!=uid: raise ValueError("No es tu turno")
 p=t["players"][uid]; to_call=t["currentBet"]-p["bet"]
 if move=="fold":
  p["folded"]=True; p["lastAction"]="Se retira"; poker_log(t,f"{p['name']} se retira")
 elif move=="check":
  if to_call>0: raise ValueError(f"Tienes que igualar {to_call} o retirarte")
  p["lastAction"]="Pasa"; t["acted"].add(uid); poker_log(t,f"{p['name']} pasa")
 elif move=="call":
  if to_call<=0: raise ValueError("No hay nada que igualar; pasa o sube")
  paid=poker_put(p,to_call); p["lastAction"]=f"Iguala {p['bet']}"+(" (all-in)" if p["allin"] else "")
  t["acted"].add(uid); poker_log(t,f"{p['name']} iguala {paid}")
 elif move in ("raise","allin"):
  if move=="allin": target=p["bet"]+p["stack"]
  else:
   try: target=int(amount)
   except Exception: raise ValueError("Cantidad de subida no válida")
  if target<=t["currentBet"]: raise ValueError("La subida tiene que superar la apuesta actual")
  if target-p["bet"]>p["stack"]: raise ValueError("No tienes tantas fichas en la mesa")
  is_allin=(target-p["bet"]==p["stack"])
  if target<t["currentBet"]+t["minRaise"] and not is_allin:
   raise ValueError(f"Subida mínima: hasta {t['currentBet']+t['minRaise']}")
  raise_size=target-t["currentBet"]
  poker_put(p,target-p["bet"])
  if raise_size>=t["minRaise"]: t["minRaise"]=raise_size
  t["currentBet"]=target; t["acted"]={uid}
  p["lastAction"]=f"Sube a {target}"+(" (all-in)" if p["allin"] else "")
  poker_log(t,f"{p['name']} sube a {target}")
 else: raise ValueError("Acción de póker no válida")
 poker_sync_escrow(c,t)
 poker_advance(c,t)
def poker_card_json(card):
 return {"r":card[0],"s":card[1]}
def poker_state(c,t,me,known_photos=None):
 poker_tick(c,t); now=time.time(); known=set(known_photos or [])
 players=[]
 for p in poker_order(t):
  q={"uid":p["uid"],"name":p["name"],"country":p["country"],"seat":p["seat"],"stack":p["stack"],
     "bet":p["bet"],"betHand":p["betHand"],"folded":p["folded"],"allin":p["allin"],
     "dealer":t.get("dealer")==p["uid"],"sb":t.get("sb")==p["uid"],"bb":t.get("bb")==p["uid"],
     "turn":t["turn"]==p["uid"],"lastAction":p["lastAction"],"online":now-p["seen"]<20,
     "left":bool(p.get("left"))}
  if p["uid"] not in known: q["photo"]=p["photo"]
  if p["uid"]==me:
   q["hole"]=[poker_card_json(x) for x in p["hole"]]
  elif t["showdown"] and not p["folded"] and p["hole"]:
   q["hole"]=[poker_card_json(x) for x in p["hole"]]
  else:
   q["holeCount"]=len(p["hole"])
  players.append(q)
 mine=t["players"].get(me)
 row=poker_balance(c,me) if me else {"chips":0,"escrow":0,"last_refill":0}
 return {"code":t["code"],"private":t["private"],"status":t["status"],"stage":t["stage"],"host":t["host"],
  "handNo":t["handNo"],"board":[poker_card_json(x) for x in t["board"]],
  "pot":sum(p["betHand"] for p in t["players"].values()),"currentBet":t["currentBet"],
  "minRaiseTo":t["currentBet"]+t["minRaise"],"turn":t["turn"],
  "secondsLeft":max(0,round(t["turnDeadline"]-now)) if t["turn"] else 0,
  "players":players,"winners":t["winners"],"log":t["log"],"emotes":t["emotes"][-12:],
  "chat":t.get("chat",[])[-50:],"voicePeers":sorted(t.get("voicePeers",[])),"history":t.get("history",[])[-10:],
  "me":me,"myStack":mine["stack"] if mine else 0,
  "toCall":max(0,t["currentBet"]-mine["bet"]) if mine else 0,
  "balance":row["chips"],"escrow":row["escrow"],"blinds":[POKER_SB,POKER_BB],"serverTime":now}


def clean_country(v):
 v=str(v or "ES").strip().upper()[:2]
 return v if v in COUNTRIES else "OT"
def clean_room(v):
 v=str(v or "internacional").strip().lower()[:30]
 if v not in ROOMS: raise ValueError("Sala no válida")
 return v
WEB=os.path.join(os.path.dirname(__file__),"index.html")
_WEB_CACHE={}
def web_asset():
 # v15 (base v14): index en memoria, gzip nivel 9 una sola vez, ETag para 304.
 try: mt=os.path.getmtime(WEB)
 except Exception: return None
 if _WEB_CACHE.get("mt")!=mt:
  b=open(WEB,'rb').read()
  _WEB_CACHE.clear(); _WEB_CACHE.update(mt=mt,raw=b,gz=gzip.compress(b,9),
   etag='"'+hashlib.sha256(b).hexdigest()[:24]+'"')
 return _WEB_CACHE
class _Row(dict):
 # Fila accesible por nombre (r["name"]) y por posición (r[0]), como sqlite3.Row.
 def __getitem__(self,k):
  if isinstance(k,int): return list(self.values())[k]
  return super().__getitem__(k)
class _Cur:
 def __init__(self,cur,lastrowid=None): self._cur=cur; self.lastrowid=lastrowid
 @property
 def rowcount(self): return self._cur.rowcount
 def fetchone(self):
  r=self._cur.fetchone(); return _Row(r) if r is not None else None
 def fetchall(self): return [_Row(r) for r in self._cur.fetchall()]
 def __iter__(self): return iter(self.fetchall())
_ID_TABLES={"users","posts","albums","photos","comments","msgs","notifs","chat_msgs","chat_reports","stories","onda_groups","user_reports","polls","onda_events","support_tickets","push_outbox"}
_PG_POOL=None
_PG_POOL_LOCK=threading.Lock()
# v21: el puerto HTTP abre SIEMPRE primero. Neon puede tardar en despertar:
# init/migraciones van en un hilo supervisor con backoff y /health responde
# degradado (ok:true, dbReady:false) en vez de que Render mate el despliegue
# por no detectar puerto. Las peticiones esperan acotado y, si la DB sigue
# despertando, devuelven 503 en español SIN haber ejecutado nada.
_DB_READY=threading.Event()
_DB_STATE={"ready":False,"attempts":0,"since":time.time(),"lastError":""}
_DB_STATE_LOCK=threading.Lock()
_WORKERS_STARTED=False
def _db_state():
 with _DB_STATE_LOCK: return dict(_DB_STATE)
def _db_mark_ready():
 with _DB_STATE_LOCK:
  _DB_STATE.update(ready=True,lastError="")
 _DB_READY.set()
def _db_mark_down(err=""):
 with _DB_STATE_LOCK:
  _DB_STATE.update(ready=False,lastError=err)
 _DB_READY.clear()
class DbConnError(Exception):
 # Conexión a Neon caída/cerrada (SSL). Nunca se muestra tal cual al usuario:
 # do_POST lo traduce a español y marca reintentable si la acción es segura.
 pass
_CONN_ERR_MSGS=("ssl connection has been closed","consuming input failed",
 "server closed the connection","connection is closed","connection already closed",
 "connection reset","broken pipe","terminating connection","connection timed out",
 "could not connect","connection refused","eof detected","the connection is lost",
 "connection not open","no connection to the server","couldn't get a connection")
def _is_conn_error(e):
 if isinstance(e,DbConnError): return True
 if type(e).__name__ in ("OperationalError","InterfaceError","PoolTimeout"): return True
 m=str(e).lower()
 return any(x in m for x in _CONN_ERR_MSGS)
# Acciones que se pueden reintentar enteras sin duplicar nada: lecturas y
# login (crear otro token es inocuo). El resto no se reintenta a ciegas.
class AuthRequired(ValueError): pass
SAFE_RETRY_ACTIONS={"login","me","feed","profilePosts","chatHistory","chatRooms",
 "messages","conversations","notifications","stories","comments","people",
 "profile","photos","albums","groups","groupPosts","events","polls","saved",
 "searchAll","leaderboards","badges","exportData","backupInfo","getPrivacy",
 "getNotifPrefs","myInvites","myReports","myTickets","moderationList",
 "chatBlocked","inviteInfo","pushStatus","gameList","zombieList","pokerList",
 "pokerBalance","liveList","typing"}
def _reset_pool():
 global _PG_POOL
 with _PG_DNS_LOCK: _PG_DNS_CACHE.update(host="",addrs=[],ts=0)
 with _PG_POOL_LOCK:
  old,_PG_POOL=_PG_POOL,None
 if old is not None:
  try: old.close()
  except Exception: pass
# v22: Render no alcanza la IPv6 de Neon (dbReady:false minutos) aunque
# v19 conectara a ratos según la dirección que eligiera libpq. Se resuelve
# el hostname SOLO a registros A y se pasa hostaddr=IPv4 manteniendo
# host=hostname: libpq marca al hostaddr pero usa host para SNI/TLS
# (Neon enruta por SNI; v23 options se descarta siempre, ver abajo)
# Sin A -> DNS normal.
# Nunca se registra URL, credenciales, hostname completo ni IPs.
_PG_DNS_CACHE={"host":"","addrs":[],"ts":0}
_PG_DNS_LOCK=threading.Lock()
def _resolve_ipv4(host,port):
 now=time.time()
 with _PG_DNS_LOCK:
  if _PG_DNS_CACHE["host"]==host and _PG_DNS_CACHE["addrs"] and now-_PG_DNS_CACHE["ts"]<300:
   return list(_PG_DNS_CACHE["addrs"])
 addrs=[]
 try:
  for fam,typ,proto,canon,sockaddr in socket.getaddrinfo(host,port,socket.AF_INET,socket.SOCK_STREAM):
   ip=sockaddr[0]
   try:
    if ipaddress.ip_address(ip).version==4 and ip not in addrs: addrs.append(ip)
   except Exception: pass
 except Exception:
  addrs=[]
 if addrs:
  with _PG_DNS_LOCK: _PG_DNS_CACHE.update(host=host,addrs=list(addrs),ts=now)
 return addrs
def _pg_conn_kwargs(url=None):
 u=urlparse(url or DATABASE_URL)
 q={}
 for k,v in parse_qsl(u.query,keep_blank_values=True): q[k]=v
 # Parámetros de ORM (Prisma etc.) que libpq rechaza como opción inválida.
 pgbouncer_flag=str(q.pop("pgbouncer","")).lower() in ("1","true","yes")
 for k in ("connection_limit","pool_timeout","schema","statement_cache_size","prepared_statement_cache_size"):
  q.pop(k,None)
 host=(u.hostname or q.pop("host","") or "").strip()
 port=u.port or int(q.pop("port",5432) or 5432)
 # v23: el pooler de Neon (PgBouncer) rechaza startup parameters como
 # options=-c statement_timeout=... (unsupported-startup-parameter) y la
 # conexión nunca abría. Lista blanca de parámetros libpq seguros: fuera
 # options (incl. endpoint=, innecesario con SNI), application_name,
 # search_path, statement_timeout y cualquier clave desconocida/ORM.
 _SAFE_Q={"sslmode","sslsni","channel_binding","sslrootcert","sslcert","sslkey","target_session_attrs","load_balance_mode","gssencmode"}
 kw={k:v for k,v in q.items() if k in _SAFE_Q}
 if u.username: kw["user"]=unquote(u.username)
 if u.password: kw["password"]=unquote(u.password)
 dbname=unquote((u.path or "").lstrip("/"))
 if dbname: kw["dbname"]=dbname
 is_neon=host.endswith(".neon.tech")
 label=host.split(".")[0] if host else ""
 is_pooler=pgbouncer_flag or label.endswith("-pooler")
 if host: kw["host"]=host
 kw["port"]=port
 # IPv4 forzada solo si host es nombre (no IP ni socket Unix).
 addrs=[]
 if host and not host.startswith("/"):
  try: ipaddress.ip_address(host)
  except Exception: addrs=_resolve_ipv4(host,port)
 if addrs:
  # Varios A: pares host/hostaddr repetidos, libpq prueba el siguiente
  # si uno no responde; SNI sigue siendo el hostname en todos.
  kw["host"]=",".join([host]*len(addrs))
  kw["hostaddr"]=",".join(addrs)
  kw["port"]=",".join([str(port)]*len(addrs))
 elif "hostaddr" in kw:
  # hostaddr heredado de la URL: si es IPv6 y no hay A, se descarta para
  # que libpq resuelva por DNS normal en vez de marcar la IPv6 muerta.
  try:
   if ipaddress.ip_address(str(kw["hostaddr"]).split(",")[0]).version==6: kw.pop("hostaddr",None)
  except Exception: pass
 if is_neon:
  if kw.get("sslmode") not in ("require","verify-ca","verify-full"): kw["sslmode"]="require"
  kw.setdefault("sslsni","1")
  # channel_binding se respeta tal cual venga (require en URLs Neon
  # actuales); no se inventa si falta por compatibilidad libpq.
 kw["connect_timeout"]=5
 if is_pooler:
  # PgBouncer transaction mode: sin prepared statements de sesión.
  kw["prepare_threshold"]=None
 return kw
def _pg_pool():
 global _PG_POOL
 if _PG_POOL is not None and getattr(_PG_POOL,"closed",False): _reset_pool()
 if _PG_POOL is None:
  with _PG_POOL_LOCK:
   if _PG_POOL is None:
    from psycopg_pool import ConnectionPool
    logging.getLogger("psycopg.pool").setLevel(logging.CRITICAL)  # sus logs traen IP/host
    # v16: Neon suspende tras ~5 min y cierra el SSL de conexiones ociosas
    # del pool -> "consuming input failed: SSL connection has been closed".
    # check valida cada conexión al sacarla (SELECT 1, descarta muertas),
    # max_idle/max_lifetime cortos renuevan antes de que Neon las cierre,
    # keepalives TCP y timeouts acotados para no colgar la petición.
    # v21: min_size=0 + open(wait=False): crear el pool NUNCA bloquea el
    # arranque ni una petición esperando a que Neon despierte. Timeouts
    # cortos (5 s) en getconn/connect: nada de esperas de 20-30 s por
    # petición. OJO reconnect_timeout LARGO (3600): con 5-20 s el pool
    # dejaba de reintentar y quedaba muerto para siempre si Neon tardaba
    # más en despertar (causa de los despliegues v20 fallidos).
    # Se usa la URL tal cual (pooler de Neon si así está en Render): el
    # pool local es pequeño (5) para no saturar el pooler.
    _ck=_pg_conn_kwargs()  # v23: sin options/startup params (pooler Neon)
    _PG_POOL=ConnectionPool("",min_size=0,max_size=5,
     kwargs={**_ck,"row_factory":dict_row,"connect_timeout":5,
      "keepalives":1,"keepalives_idle":30,"keepalives_interval":10,
      "keepalives_count":3},
     check=ConnectionPool.check_connection,
     max_idle=60,max_lifetime=300,timeout=5,reconnect_timeout=3600,open=False)
    _PG_POOL.open(wait=False)
 return _PG_POOL
class _Pg:
 # Adaptador mínimo: el resto del código usa SQL estilo SQLite con ? y lastrowid.
 def __init__(self):
  self._pool=None; self._dirty=False; self._c=None; self._tmo=False
  self._checkout()
 def _checkout(self):
  self._tmo=False
  try:
   self._pool=_pg_pool(); self._c=self._pool.getconn(timeout=5)
   if getattr(self._c,"closed",0) or getattr(self._c,"broken",False):
    self._discard(); self._c=self._pool.getconn(timeout=5)
  except Exception as e:
   if _is_conn_error(e): raise DbConnError(type(e).__name__)
   # Solo si el pool no existe (falta psycopg_pool): conexión directa corta.
   # Si el pool existe pero Neon no responde NO se reintenta por directo:
   # eso duplicaba la espera y saltaba el pooler.
   if type(e).__name__ not in ("ImportError","ModuleNotFoundError"):
    raise DbConnError(type(e).__name__)
   try: self._pool=None; self._c=psycopg.connect(**_pg_conn_kwargs(),row_factory=dict_row,connect_timeout=5)
   except Exception as e2: raise DbConnError(type(e2).__name__)
 def _discard(self):
  # Devuelve la conexión muerta al pool marcada para cerrar: no se reutiliza.
  c,self._c=self._c,None; self._tmo=False
  if c is None: return
  try:
   if self._pool is not None: self._pool.putconn(c,close=True)
   else: c.close()
  except Exception: pass
 def _run(self,q,params):
  if not self._tmo:
   # v23: timeouts DENTRO de la transacción (SET LOCAL), compatibles con
   # PgBouncer transaction mode; nunca como startup parameter options.
   # psycopg abre transacción con la primera sentencia: SET LOCAL vale
   # para toda ella y se limpia solo al commit/rollback, sin filtrarse
   # a la siguiente conexión del pooler.
   self._c.execute("SET LOCAL statement_timeout=15000")
   self._c.execute("SET LOCAL lock_timeout=10000")
   self._tmo=True
  m=re.match(r"(?is)\s*INSERT INTO (\w+)",q); lastrowid=None
  if m and m.group(1).lower() in _ID_TABLES and "RETURNING" not in q.upper():
   q=q.rstrip().rstrip(";")+" RETURNING id"
   cur=self._c.execute(q,params); row=cur.fetchone(); lastrowid=row["id"] if row else None
   return _Cur(cur,lastrowid)
  return _Cur(self._c.execute(q,params))
 def execute(self,sql,params=()):
  # v33: escapar % literal (LIKE 'prueba %', 'data:%') antes de ?->%s;
  # si no, psycopg lo trata como placeholder y feed/historias/gente
  # devolvían 500 en Postgres (producción) aunque SQLite pasaba.
  q=sql.replace("%","%%").replace("?","%s").replace(" LIKE "," ILIKE ")
  if q.lstrip().upper().startswith("INSERT OR IGNORE"):
   q=re.sub(r"(?i)INSERT OR IGNORE","INSERT",q,count=1).rstrip().rstrip(";")+" ON CONFLICT DO NOTHING"
  write=bool(re.match(r"(?is)\s*(INSERT|UPDATE|DELETE|CREATE|ALTER|DROP)",q))
  for intento in (1,2,3):
   try:
    r=self._run(q,params)
    if write: self._dirty=True
    return r
   except Exception as e:
    if not _is_conn_error(e): raise
    # Conexión muerta: la transacción sin confirmar se pierde en Neon.
    # Solo se reintenta la consulta si aún no hubo escrituras en esta
    # petición (login/lecturas: el caso de la captura); si las hubo, se
    # aborta limpio y do_POST decide reintento entero si es seguro.
    self._discard()
    if self._dirty or intento==3: raise DbConnError(type(e).__name__)
    time.sleep(0.3*intento); self._checkout()
 def executescript(self,script):
  for stmt in script.split(";"):
   if stmt.strip(): self.execute(stmt)
 def commit(self):
  try: self._c.commit(); self._dirty=False; self._tmo=False
  except Exception as e:
   if _is_conn_error(e): self._discard(); raise DbConnError(type(e).__name__)
   raise
 def close(self):
  if self._c is None: return
  try: self._c.rollback(); self._tmo=False
  except Exception:
   self._discard(); return
  c,self._c=self._c,None
  try:
   if self._pool is not None: self._pool.putconn(c)
   else: c.close()
  except Exception: pass
def db():
 if USE_PG: return _Pg()
 c=sqlite3.connect(DB,timeout=10); c.row_factory=sqlite3.Row
 try:
  c.execute('PRAGMA journal_mode=WAL'); c.execute('PRAGMA synchronous=NORMAL'); c.execute('PRAGMA busy_timeout=10000')
 except Exception: pass
 return c
# v15 (base v14): conexión perezosa: acciones solo-en-memoria (callPoll, juegos) no tocan Neon.
class _LazyDb:
 def __init__(self): self._c=None
 def _open(self):
  if self._c is None: self._c=db()
  return self._c
 def execute(self,*a,**k): return self._open().execute(*a,**k)
 def executescript(self,*a,**k): return self._open().executescript(*a,**k)
 def commit(self):
  if self._c is not None: self._c.commit()
 def close(self):
  if self._c is not None: self._c.close(); self._c=None
_TOKEN_CACHE={}; _TOKEN_CACHE_LOCK=threading.Lock()
_RATE={}; _RATE_LOCK=threading.Lock()
def rate_ok(key,limit,window):
 now=time.time()
 with _RATE_LOCK:
  hits=[t for t in _RATE.get(key,[]) if now-t<window]
  if len(hits)>=limit: _RATE[key]=hits; return False
  hits.append(now); _RATE[key]=hits
  if len(_RATE)>10000: _RATE.clear()
  return True
def rate_peek(key,limit,window):
 now=time.time()
 with _RATE_LOCK:
  hits=[t for t in _RATE.get(key,[]) if now-t<window]; _RATE[key]=hits
  return len(hits)<limit
def rate_hit(key):
 with _RATE_LOCK: _RATE.setdefault(key,[]).append(time.time())
def token_uid(c,tok):
 h=hashlib.sha256(tok.encode()).hexdigest(); now=time.time()
 with _TOKEN_CACHE_LOCK:
  hit=_TOKEN_CACHE.get(h)
  if hit and hit[1]>now: return hit[0]
 r=c.execute("SELECT uid,ts FROM tokens WHERE t=?",(h,)).fetchone()
 uid=r[0] if r else None
 if uid:
  ts=int(r[1] or 0); ts=ts//1000 if ts>10**12 else ts
  if ts and now-ts>180*86400:
   c.execute("DELETE FROM tokens WHERE t=?",(h,)); uid=None
  elif ts and now-ts>30*86400:
   c.execute("UPDATE tokens SET ts=? WHERE t=?",(int(now),h))
 if uid:
  with _TOKEN_CACHE_LOCK:
   if len(_TOKEN_CACHE)>5000: _TOKEN_CACHE.clear()
   _TOKEN_CACHE[h]=(uid,now+300)
 return uid
SCHEMA_VERSION=28
def init():
 c=db()
 # v21 vía rápida: si el esquema ya está aplicado, una sola consulta en vez
 # de ~100 DDL contra Neon en cada arranque/reconexión.
 try:
  r=c.execute("SELECT v FROM meta WHERE k='schema_version'").fetchone()
  if r and int(r[0])>=SCHEMA_VERSION:
   c.close(); return
 except Exception:
  try: c.close()
  except Exception: pass
  c=db()
 idcol="BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY" if USE_PG else "INTEGER PRIMARY KEY"
 big="BIGINT" if USE_PG else "INTEGER"
 c.executescript(f"""
 CREATE TABLE IF NOT EXISTS users(id {idcol},name TEXT,email TEXT UNIQUE,salt TEXT,hash TEXT,bio TEXT DEFAULT '',city TEXT DEFAULT '',status TEXT DEFAULT '',photo TEXT DEFAULT '',country TEXT DEFAULT 'ES',ts {big});
 CREATE TABLE IF NOT EXISTS tokens(t TEXT PRIMARY KEY,uid {big},ts {big});
 CREATE TABLE IF NOT EXISTS posts(id {idcol},uid {big},wall {big},text TEXT,photo TEXT DEFAULT '',ts {big});
 CREATE TABLE IF NOT EXISTS albums(id {idcol},uid {big},title TEXT,ts {big});
 CREATE TABLE IF NOT EXISTS photos(id {idcol},uid {big},album {big},caption TEXT,photo TEXT,ts {big});
 CREATE TABLE IF NOT EXISTS comments(id {idcol},kind TEXT,target {big},uid {big},text TEXT,ts {big});
 CREATE TABLE IF NOT EXISTS likes(kind TEXT,target {big},uid {big},PRIMARY KEY(kind,target,uid));
 CREATE TABLE IF NOT EXISTS follows(a {big},b {big},PRIMARY KEY(a,b));
 CREATE TABLE IF NOT EXISTS msgs(id {idcol},frm {big},tou {big},text TEXT,ts {big},read INTEGER DEFAULT 0);
 CREATE TABLE IF NOT EXISTS notifs(id {idcol},uid {big},frm {big},text TEXT,ts {big},read INTEGER DEFAULT 0);
 CREATE TABLE IF NOT EXISTS chat_msgs(id {idcol},room TEXT,uid {big},text TEXT,ts {big});
 CREATE TABLE IF NOT EXISTS chat_presence(uid {big} PRIMARY KEY,room TEXT,ts {big});
 CREATE TABLE IF NOT EXISTS chat_reports(id {idcol},msg {big},reporter {big},reason TEXT,ts {big},UNIQUE(msg,reporter));
 CREATE TABLE IF NOT EXISTS blocks(a {big},b {big},PRIMARY KEY(a,b));
 CREATE TABLE IF NOT EXISTS mutes(a {big},b {big},PRIMARY KEY(a,b));
 CREATE TABLE IF NOT EXISTS poker_chips(uid {big} PRIMARY KEY,chips {big} DEFAULT 5000,escrow {big} DEFAULT 0,last_refill {big} DEFAULT 0);
 CREATE TABLE IF NOT EXISTS reactions(kind TEXT,target {big},uid {big},reaction TEXT,ts {big},PRIMARY KEY(kind,target,uid));
 CREATE TABLE IF NOT EXISTS stories(id {idcol},uid {big},photo TEXT DEFAULT '',video TEXT DEFAULT '',thumb TEXT DEFAULT '',text TEXT DEFAULT '',ts {big},expires {big});
 CREATE TABLE IF NOT EXISTS onda_groups(id {idcol},creator {big},name TEXT,topic TEXT DEFAULT '',description TEXT DEFAULT '',photo TEXT DEFAULT '',ts {big});
 CREATE TABLE IF NOT EXISTS group_members(group_id {big},uid {big},ts {big},PRIMARY KEY(group_id,uid));
 CREATE TABLE IF NOT EXISTS saved(uid {big},kind TEXT,target {big},ts {big},PRIMARY KEY(uid,kind,target));
 CREATE TABLE IF NOT EXISTS msg_reactions(kind TEXT,target {big},uid {big},reaction TEXT,PRIMARY KEY(kind,target,uid));
 CREATE TABLE IF NOT EXISTS user_reports(id {idcol},reporter {big},reported {big},reason TEXT DEFAULT '',ts {big},UNIQUE(reporter,reported));
 CREATE INDEX IF NOT EXISTS idx_chat_room_id ON chat_msgs(room,id);
 CREATE INDEX IF NOT EXISTS idx_msgs_pair ON msgs(frm,tou,id);
 CREATE INDEX IF NOT EXISTS idx_msgs_unread ON msgs(tou,read);
 CREATE INDEX IF NOT EXISTS idx_msgs_tou_frm ON msgs(tou,frm,id);
 CREATE INDEX IF NOT EXISTS idx_posts_wall ON posts(wall,id);
 CREATE INDEX IF NOT EXISTS idx_follows_b ON follows(b,a);
 CREATE INDEX IF NOT EXISTS idx_notifs_uid ON notifs(uid,ts);
 CREATE INDEX IF NOT EXISTS idx_posts_ts ON posts(ts);
 CREATE INDEX IF NOT EXISTS idx_comments_target ON comments(kind,target);
 CREATE INDEX IF NOT EXISTS idx_photos_uid ON photos(uid,ts);
 CREATE INDEX IF NOT EXISTS idx_reactions_target ON reactions(kind,target);
 CREATE INDEX IF NOT EXISTS idx_stories_expires ON stories(expires);
 CREATE INDEX IF NOT EXISTS idx_group_members_uid ON group_members(uid);
 CREATE INDEX IF NOT EXISTS idx_saved_uid ON saved(uid,ts);
 CREATE INDEX IF NOT EXISTS idx_posts_uid_id ON posts(uid,id);
 CREATE INDEX IF NOT EXISTS idx_comments_kind_target_id ON comments(kind,target,id);
 CREATE INDEX IF NOT EXISTS idx_notifs_uid_read ON notifs(uid,read);
 CREATE INDEX IF NOT EXISTS idx_stories_uid_expires ON stories(uid,expires);
 CREATE INDEX IF NOT EXISTS idx_group_members_group ON group_members(group_id,uid);
 CREATE INDEX IF NOT EXISTS idx_photos_album ON photos(album,id);
 CREATE INDEX IF NOT EXISTS idx_tokens_uid ON tokens(uid);
 CREATE INDEX IF NOT EXISTS idx_msgs_tou_read ON msgs(tou,read,id);
 CREATE TABLE IF NOT EXISTS invites(code TEXT PRIMARY KEY,uid {big},kind TEXT DEFAULT 'app',target TEXT DEFAULT '',uses {big} DEFAULT 0,max_uses {big} DEFAULT 0,expires {big} DEFAULT 0,ts {big});
 CREATE INDEX IF NOT EXISTS idx_invites_uid ON invites(uid,ts);
 CREATE TABLE IF NOT EXISTS push_tokens(uid {big},token TEXT,platform TEXT DEFAULT 'android',ts {big},PRIMARY KEY(uid,token));
 CREATE TABLE IF NOT EXISTS push_outbox(id {idcol},uid {big},title TEXT,body TEXT,kind TEXT DEFAULT '',data TEXT DEFAULT '{{}}',sent INTEGER DEFAULT 0,ts {big});
 CREATE INDEX IF NOT EXISTS idx_push_outbox_sent ON push_outbox(sent,id);
 CREATE TABLE IF NOT EXISTS polls(id {idcol},uid {big},question TEXT,options TEXT,group_id {big} DEFAULT 0,ts {big},closes {big} DEFAULT 0);
 CREATE TABLE IF NOT EXISTS poll_votes(poll {big},uid {big},choice {big},ts {big},PRIMARY KEY(poll,uid));
 CREATE TABLE IF NOT EXISTS onda_events(id {idcol},uid {big},title TEXT,description TEXT DEFAULT '',place TEXT DEFAULT '',starts {big},ts {big});
 CREATE TABLE IF NOT EXISTS event_rsvp(event {big},uid {big},status TEXT,ts {big},PRIMARY KEY(event,uid));
 CREATE TABLE IF NOT EXISTS zombie_records(uid {big} PRIMARY KEY,best_wave {big} DEFAULT 0,best_score {big} DEFAULT 0,ts {big});
 CREATE TABLE IF NOT EXISTS support_tickets(id {idcol},uid {big},subject TEXT,body TEXT,status TEXT DEFAULT 'open',ts {big});
 CREATE TABLE IF NOT EXISTS media_blobs(hash TEXT PRIMARY KEY,mime TEXT,data {"BYTEA" if USE_PG else "BLOB"},size {big},ts {big});
 CREATE TABLE IF NOT EXISTS social_accounts(provider TEXT,provider_uid TEXT,uid {big},email TEXT DEFAULT '',ts {big},PRIMARY KEY(provider,provider_uid));
 CREATE TABLE IF NOT EXISTS oauth_states(state TEXT PRIMARY KEY,provider TEXT,verifier TEXT,age_ok INTEGER DEFAULT 0,return_to TEXT DEFAULT 'app',expires {big});
 CREATE TABLE IF NOT EXISTS oauth_codes(code TEXT PRIMARY KEY,uid {big},expires {big});
 CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v TEXT);
 CREATE INDEX IF NOT EXISTS idx_events_starts ON onda_events(starts,id);
 CREATE INDEX IF NOT EXISTS idx_polls_id ON polls(id);
 CREATE INDEX IF NOT EXISTS idx_users_name ON users(name);
 CREATE INDEX IF NOT EXISTS idx_users_city ON users(city);
 CREATE INDEX IF NOT EXISTS idx_groups_ts ON onda_groups(ts,id);
 CREATE INDEX IF NOT EXISTS idx_stories_ts ON stories(ts,id);
 """)
 def _add_cols(table,cols):
  # ALTER idempotente en Postgres y SQLite (migraciones v10 sin perder datos).
  if USE_PG:
   for n,t in cols.items(): c.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {n} {t}")
  else:
   existing={r[1] for r in c.execute(f"PRAGMA table_info({table})")}
   for n,t in cols.items():
    if n not in existing: c.execute(f"ALTER TABLE {table} ADD COLUMN {n} {t}")
 _add_cols("users",{"country":"TEXT DEFAULT 'ES'","last_seen":f"{big} DEFAULT 0",
  "privacy_profile":"TEXT DEFAULT 'public'","privacy_write":"TEXT DEFAULT 'everyone'",
  "privacy_call":"TEXT DEFAULT 'everyone'","privacy_photos":"TEXT DEFAULT 'everyone'",
  "notif_prefs":"TEXT DEFAULT '{}'","invite_code":"TEXT DEFAULT ''",
  "recovery_hash":"TEXT DEFAULT ''","email_verified":"INTEGER DEFAULT 0","verify_code_hash":"TEXT DEFAULT ''","verify_expires":f"{big} DEFAULT 0","lang":"TEXT DEFAULT 'es'","frame":"TEXT DEFAULT ''","cover":"TEXT DEFAULT ''"})
 _add_cols("user_reports",{"status":"TEXT DEFAULT 'open'","reviewed_ts":f"{big} DEFAULT 0"})
 _add_cols("chat_reports",{"status":"TEXT DEFAULT 'open'","reviewed_ts":f"{big} DEFAULT 0"})
 _add_cols("posts",{"visibility":"TEXT DEFAULT 'public'","publish_at":f"{big} DEFAULT 0","video":"TEXT DEFAULT ''","thumb":"TEXT DEFAULT ''",
  "group_id":f"{big} DEFAULT 0","shared_kind":"TEXT DEFAULT ''","shared_target":f"{big} DEFAULT 0"})
 _attach_cols={"attach_name":"TEXT DEFAULT ''","attach_mime":"TEXT DEFAULT ''",
  "attach_data":"TEXT DEFAULT ''","attach_kind":"TEXT DEFAULT ''","attach_duration":f"{big} DEFAULT 0",
  "reply_to":f"{big} DEFAULT 0","reply_text":"TEXT DEFAULT ''"}
 _add_cols("msgs",_attach_cols); _add_cols("chat_msgs",_attach_cols)
 c.executescript("""
 CREATE INDEX IF NOT EXISTS idx_posts_group_id ON posts(group_id,id);
 CREATE INDEX IF NOT EXISTS idx_posts_shared ON posts(shared_kind,shared_target);
 """)
 # Los "me gusta" antiguos pasan a reacciones 'like' (sin duplicar).
 c.execute("INSERT OR IGNORE INTO reactions(kind,target,uid,reaction,ts) SELECT kind,target,uid,'like',? FROM likes",(int(time.time()*1000),))
 c.execute("DELETE FROM meta WHERE k='schema_version'")
 c.execute("INSERT INTO meta(k,v) VALUES('schema_version',?)",(str(SCHEMA_VERSION),))
 c.commit(); c.close()
def _start_workers_once():
 global _WORKERS_STARTED
 with _DB_STATE_LOCK:
  if _WORKERS_STARTED: return
  _WORKERS_STARTED=True
 threading.Thread(target=push_worker,daemon=True).start()
 _schedule_media_migration(2)
def _db_supervisor():
 # Hilo único: intenta init con backoff hasta que Neon responda; si más
 # tarde una petición detecta la DB caída y limpia _DB_READY, vuelve a
 # intentarlo (vía rápida de esquema: 1 consulta). Nunca bloquea HTTP.
 backoff=1
 while True:
  if _DB_READY.is_set():
   time.sleep(2); backoff=1; continue
  with _DB_STATE_LOCK: _DB_STATE["attempts"]+=1
  try:
   init(); _db_mark_ready(); _start_workers_once()
   print("DB lista (intentos:",_db_state()["attempts"],")",flush=True)
   backoff=1
  except Exception as e:
   # Solo la clase del error en logs: nunca la URL ni credenciales.
   _db_mark_down(type(e).__name__); _reset_pool()
   print("DB despertando, reintento en",backoff,"s:",type(e).__name__,flush=True)
   time.sleep(backoff); backoff=min(backoff*2,10)
def pw(salt,p,iters=600000): return hashlib.pbkdf2_hmac('sha256',p.encode(),bytes.fromhex(salt),iters).hex()
def pw_verify(salt,p,stored):
 return pw_verify_status(salt,p,stored)>0
def pw_verify_status(salt,p,stored):
 # 2=actual 600k, 1=antiguo 200k (migrar), 0=no. Una sola pasada cara:
 # antes login verificaba 600k y luego recalculaba otros 600k para
 # comprobar migración, duplicando la espera en Render gratis.
 if hmac.compare_digest(pw(salt,p),stored): return 2
 if hmac.compare_digest(pw(salt,p,200000),stored): return 1
 return 0
def valid_photo(s):
 if not s: return True
 try: decode_photo(s); return True
 except Exception: return False
def decode_photo(s):
 # Valida que sea imagen real (jpeg/png/webp), la re-codifica a JPEG reducido
 # (máx 1080 px, calidad 82, sin metadatos) y devuelve los bytes JPEG.
 if not s or len(s)>2800000: raise ValueError("Foto no válida o demasiado grande")
 m=re.match(r"^data:image/(jpeg|png|webp);base64,(.+)$",s,re.S)
 if not m: raise ValueError("Foto no válida")
 try: raw=base64.b64decode(m.group(2),validate=True)
 except Exception: raise ValueError("Foto no válida")
 if len(raw)>2100000: raise ValueError("Foto demasiado grande")
 magic={"jpeg":b"\xff\xd8","png":b"\x89PNG","webp":b"RIFF"}[m.group(1)]
 if not raw.startswith(magic): raise ValueError("Foto no válida")
 if Image is None: return raw if m.group(1)=="jpeg" else (_ for _ in ()).throw(ValueError("Foto no válida"))
 try:
  img=Image.open(io.BytesIO(raw)); img.load()
  if img.format not in ("JPEG","PNG","WEBP"): raise ValueError("Foto no válida")
  if img.width>8000 or img.height>8000 or img.width*img.height>40000000: raise ValueError("Foto demasiado grande")
  img=img.convert("RGB"); img.thumbnail((1080,1080))
  buf=io.BytesIO(); img.save(buf,"JPEG",quality=82,optimize=True); return buf.getvalue()
 except ValueError: raise
 except Exception: raise ValueError("Foto no válida")
def store_photo(s,c=None):
 # Devuelve lo que se guarda en DB: marcador forti-photo:<clave> si hay S3,
 # o data URI base64 si no (modo v6). Subida solo vía servidor autenticado.
 jpg=decode_photo(s)
 if USE_S3:
  key="photos/"+secrets.token_hex(16)+".jpg"; s3_put(key,jpg); return PHOTO_PREFIX+key
 return _store_blob(c,jpg,"image/jpeg")
def decode_video(s):
 # Vídeo corto: MP4/WebM en data URI, crudo máximo ~2,4 MB (POST de 3,5 MB).
 if not isinstance(s,str) or not s: raise ValueError("Vídeo no válido")
 m=re.match(r"^data:video/(mp4|webm);base64,(.+)$",s,re.S)
 if not m: raise ValueError("Vídeo no válido: debe ser MP4 o WebM")
 if len(m.group(2))>3400000: raise ValueError("Vídeo demasiado grande: máximo unos 2,4 MB. Recórtalo o comprímelo")
 try: raw=base64.b64decode(m.group(2),validate=True)
 except Exception: raise ValueError("Vídeo no válido")
 if len(raw)>VIDEO_MAX_RAW: raise ValueError("Vídeo demasiado grande: máximo unos 2,4 MB. Recórtalo o comprímelo")
 if not raw: raise ValueError("Vídeo no válido")
 if m.group(1)=="mp4" and not (len(raw)>8 and raw[4:8]==b"ftyp"): raise ValueError("Vídeo no válido: no parece un MP4")
 if m.group(1)=="webm" and not raw.startswith(b"\x1a\x45\xdf\xa3"): raise ValueError("Vídeo no válido: no parece un WebM")
 return m.group(1),raw
def store_video(s,c=None):
 ext,raw=decode_video(s)
 if USE_S3:
  key="videos/"+secrets.token_hex(16)+"."+ext; s3_put(key,raw,"video/"+ext); return VIDEO_PREFIX+key
 return _store_blob(c,raw,"video/"+ext)
# Adjuntos: extensión -> (mimes aceptados, categoría). La categoría debe casar
# con kind (voice=audio, image=imagen, video=vídeo, file=documento).
ATTACH_TYPES={
 "webm":({"audio/webm","video/webm"},"audio"),"ogg":({"audio/ogg","application/ogg"},"audio"),
 "mp4":({"audio/mp4","video/mp4","application/mp4"},"media"),"m4a":({"audio/mp4","audio/x-m4a"},"audio"),
 "mp3":({"audio/mpeg"},"audio"),"wav":({"audio/wav","audio/x-wav","audio/wave"},"audio"),
 "jpg":({"image/jpeg"},"image"),"jpeg":({"image/jpeg"},"image"),
 "png":({"image/png"},"image"),"webp":({"image/webp"},"image"),"gif":({"image/gif"},"image"),
 "pdf":({"application/pdf"},"file"),"txt":({"text/plain"},"file"),
 "doc":({"application/msword"},"file"),
 "docx":({"application/vnd.openxmlformats-officedocument.wordprocessingml.document"},"file"),
 "xls":({"application/vnd.ms-excel"},"file"),
 "xlsx":({"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"},"file"),
 "ppt":({"application/vnd.ms-powerpoint"},"file"),
 "pptx":({"application/vnd.openxmlformats-officedocument.presentationml.presentation"},"file"),
 "zip":({"application/zip","application/x-zip-compressed"},"file")}
FILE_MIME_BY_EXT={"webm":"audio/webm","ogg":"audio/ogg","mp4":"video/mp4","m4a":"audio/mp4",
 "mp3":"audio/mpeg","wav":"audio/wav","jpg":"image/jpeg","jpeg":"image/jpeg","png":"image/png",
 "webp":"image/webp","pdf":"application/pdf","txt":"text/plain","doc":"application/msword",
 "docx":"application/vnd.openxmlformats-officedocument.wordprocessingml.document",
 "xls":"application/vnd.ms-excel",
 "xlsx":"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
 "ppt":"application/vnd.ms-powerpoint",
 "pptx":"application/vnd.openxmlformats-officedocument.presentationml.presentation",
 "zip":"application/zip"}
def _attach_magic_ok(ext,raw):
 if ext=="webm": return raw.startswith(b"\x1a\x45\xdf\xa3")
 if ext=="ogg": return raw.startswith(b"OggS")
 if ext in ("mp4","m4a"): return len(raw)>8 and raw[4:8]==b"ftyp"
 if ext=="mp3": return raw.startswith(b"ID3") or (len(raw)>1 and raw[0]==0xFF and raw[1]&0xE0==0xE0)
 if ext=="wav": return len(raw)>12 and raw[:4]==b"RIFF" and raw[8:12]==b"WAVE"
 if ext in ("jpg","jpeg"): return raw.startswith(b"\xff\xd8")
 if ext=="png": return raw.startswith(b"\x89PNG")
 if ext=="webp": return len(raw)>12 and raw[:4]==b"RIFF" and raw[8:12]==b"WEBP"
 if ext=="gif": return raw.startswith((b"GIF87a",b"GIF89a"))
 if ext=="pdf": return raw.startswith(b"%PDF")
 if ext in ("doc","xls","ppt"): return raw.startswith(bytes.fromhex("d0cf11e0a1b11ae1"))
 if ext in ("docx","xlsx","pptx","zip"): return raw.startswith((b"PK\x03\x04",b"PK\x05\x06",b"PK\x07\x08"))
 if ext=="txt":
  if b"\x00" in raw: return False
  try: txt=raw.decode("utf-8")
  except Exception: return False
  head=txt.lstrip().lower()[:200]
  return not head.startswith(("<!doctype html","<html","<script","<svg","<?xml"))
 return False
def store_attachment(att,c=None):
 # Devuelve columnas attach_* listas para guardar. Rechaza ejecutables,
 # scripts, HTML/SVG y mime que no coincida con la extensión o el magic.
 if not isinstance(att,dict): raise ValueError("Adjunto no válido")
 kind=str(att.get("kind","")).strip().lower()
 if kind not in ("voice","file","image","video"): raise ValueError("Tipo de adjunto no válido (voice, file, image o video)")
 name=str(att.get("name","")).replace("\\","/").split("/")[-1].strip()[:120]
 if not name or "." not in name: raise ValueError("El adjunto necesita un nombre con extensión")
 ext=name.rsplit(".",1)[1].lower()
 if ext not in ATTACH_TYPES: raise ValueError(f"Tipo de archivo no permitido: .{ext}")
 mimes,cat=ATTACH_TYPES[ext]
 data=att.get("data","")
 if not isinstance(data,str): raise ValueError("Adjunto no válido")
 m=re.match(r"^data:([^;,]+)(?:;[^,]*)?;base64,(.+)$",data,re.S)
 if not m: raise ValueError("Adjunto no válido: se espera un data URI base64")
 mime=m.group(1).strip().lower()
 if mime not in mimes: raise ValueError("El tipo del adjunto no coincide con su extensión")
 # kind <-> categoría (mp4/webm pueden ser voz/vídeo según el mime)
 if ext=="webm": cat="voice" if mime=="audio/webm" else "video"
 elif ext=="mp4": cat="voice" if mime=="audio/mp4" else "video"
 elif cat=="audio": cat="voice"
 if kind!=cat: raise ValueError("El tipo de adjunto no coincide con el archivo")
 duration=att.get("duration",0)
 if duration is None: duration=0
 if isinstance(duration,bool) or not isinstance(duration,(int,float)): raise ValueError("Duración no válida")
 duration=int(round(duration))
 if duration<0: raise ValueError("Duración no válida")
 if kind=="voice" and duration>120: raise ValueError("Nota de voz demasiado larga: máximo 120 segundos")
 if kind!="voice" and duration>3600: raise ValueError("Duración no válida")
 if len(m.group(2))>3400000: raise ValueError("Adjunto demasiado grande: máximo unos 2,4 MB")
 try: raw=base64.b64decode(m.group(2),validate=True)
 except Exception: raise ValueError("Adjunto no válido")
 if not raw: raise ValueError("Adjunto vacío")
 if len(raw)>ATTACH_MAX_RAW: raise ValueError("Adjunto demasiado grande: máximo unos 2,4 MB")
 head=raw[:512].lstrip().lower()
 if raw.startswith((b"MZ",b"\x7fELF",b"#!")) or head.startswith((b"<!doctype html",b"<html",b"<script",b"<svg")):
  raise ValueError("Tipo de archivo no permitido")
 if not _attach_magic_ok(ext,raw): raise ValueError("El contenido del adjunto no coincide con su extensión")
 if USE_S3:
  key="files/"+secrets.token_hex(16)+"."+ext; s3_put(key,raw,mime); stored=FILE_PREFIX+key
 else:
  stored=_store_blob(c,raw,mime)
 return {"attach_name":name,"attach_mime":mime,"attach_data":stored,
         "attach_kind":kind,"attach_duration":duration}
EMPTY_ATTACH={"attach_name":"","attach_mime":"","attach_data":"","attach_kind":"","attach_duration":0}
def attach_out(x):
 # attach_data interno -> attach_url visible (URL /file/<clave> o data URI).
 x["attach_url"]=x.pop("attach_data","") or ""
 for k,v in EMPTY_ATTACH.items():
  if k!="attach_data": x.setdefault(k,v)
 x["attach_duration"]=int(x.get("attach_duration") or 0)
 return x
def delete_stored_photo(stored):
 if isinstance(stored,str) and stored.startswith(MEDIA_PREFIX):
  h=stored[len(MEDIA_PREFIX):]
  if _MEDIA_RE.match(h):
   try:
    c=db(); c.execute("DELETE FROM media_blobs WHERE hash=?",(h,)); c.commit(); c.close(); _MEDIA_KNOWN.discard(h)
   except Exception: pass
  return
 if not USE_S3 or not isinstance(stored,str): return
 for prefix,rx in ((PHOTO_PREFIX,_PHOTO_KEY_RE),(VIDEO_PREFIX,_VIDEO_KEY_RE),(FILE_PREFIX,_FILE_KEY_RE)):
  if stored.startswith(prefix):
   key=stored[len(prefix):]
   if rx.match(key): s3_delete(key)
   return
def media_refs(c,stored):
 # Referencias a un objeto S3 (compartidos/historias reutilizan la clave):
 # solo se borra del bucket cuando ya no queda ninguna.
 if not isinstance(stored,str) or not stored.startswith((MEDIA_PREFIX,PHOTO_PREFIX,VIDEO_PREFIX,FILE_PREFIX)): return 0
 total=0
 for tbl,col in (("users","photo"),("users","cover"),("posts","photo"),("posts","video"),("posts","thumb"),
                 ("photos","photo"),("stories","photo"),("stories","video"),("stories","thumb"),
                 ("onda_groups","photo"),("msgs","attach_data"),("chat_msgs","attach_data")):
  total+=c.execute(f"SELECT COUNT(*) FROM {tbl} WHERE {col}=?",(stored,)).fetchone()[0]
 return total
def user_row(c,r):
 if not r: return None
 d=dict(r)
 for _k in ('salt','hash','recovery_hash','verify_code_hash','verify_expires'): d.pop(_k,None)
 return d
NOTIF_TYPES=("messages","comments","reactions","friends","groups","calls","live","games")
def notif_prefs_of(c,uid):
 try:
  r=c.execute("SELECT notif_prefs FROM users WHERE id=?",(uid,)).fetchone()
  prefs=json.loads(r[0] or "{}") if r else {}
  return {k:bool(prefs.get(k,True)) for k in NOTIF_TYPES}
 except Exception: return {k:True for k in NOTIF_TYPES}
def notify(c,uid,frm,text,kind="friends"):
 # v19: preferencias + remitente en una consulta (antes 2 viajes a Neon).
 if uid==frm: return
 r=c.execute("SELECT (SELECT notif_prefs FROM users WHERE id=?) AS prefs,(SELECT name FROM users WHERE id=?) AS sname",(uid,frm)).fetchone()
 try: prefs=json.loads((r[0] if r else None) or "{}")
 except Exception: prefs={}
 if not prefs.get(kind,True): return
 c.execute("INSERT INTO notifs(uid,frm,text,ts) VALUES(?,?,?,?)",(uid,frm,text,int(time.time()*1000)))
 try:
  _qh=prefs.get("quietFrom"); _qt=prefs.get("quietTo")
  if isinstance(_qh,int) and isinstance(_qt,int) and _qh!=_qt:
   _hour=time.localtime().tm_hour
   _quiet=_qh<=_hour<_qt if _qh<_qt else (_hour>=_qh or _hour<_qt)
   if _quiet: return
  title=((r[1] if r else None) or "Monstruito")+" · Monstruito"
  c.execute("INSERT INTO push_outbox(uid,title,body,kind,data,ts) VALUES(?,?,?,?,?,?)",
   (uid,title,text,kind,json.dumps({"kind":kind,"from":frm,"dm":frm if kind=="messages" else "","screen":{"messages":"mensajes","comments":"notificaciones","reactions":"notificaciones","calls":"mensajes","live":"directos"}.get(kind,"notificaciones")}),int(time.time()*1000)))
 except Exception: pass
def can_access(c,viewer,owner,field):
 # Privacidad v11: everyone|followers|nobody. El dueño siempre puede.
 # 'followers' = gente que el dueño ha añadido (follows dueño->viewer) o que le sigue.
 if viewer==owner: return True
 r=c.execute(f"SELECT {field} FROM users WHERE id=?",(owner,)).fetchone()
 level=(r[0] if r else None) or "everyone"
 if field=="privacy_profile" and level=="public": return True
 if level in ("everyone","public"): return True
 if level=="nobody" or level=="private": return False
 if level=="followers":
  return bool(c.execute("SELECT 1 FROM follows WHERE (a=? AND b=?) OR (a=? AND b=?)",(owner,viewer,viewer,owner)).fetchone())
 return True
def is_admin(c,uid):
 emails=[e.strip().lower() for e in (os.environ.get("MONSTRUITO_ADMIN_EMAILS") or os.environ.get("ONDA_ADMIN_EMAILS","")).split(",") if e.strip()]
 if not emails: return False
 r=c.execute("SELECT email FROM users WHERE id=?",(uid,)).fetchone()
 return bool(r and r[0].lower() in emails)
def strip_known(obj,known):
 # v9: no reenviar la foto de perfil (base64 grande) de quien el cliente ya tiene en caché
 if not known: return obj
 if isinstance(obj,dict):
  uid=obj.get("uid") or obj.get("frm")
  if uid in known and isinstance(obj.get("uphoto"),str) and obj["uphoto"].startswith("data:"): obj=dict(obj); obj["uphoto"]=""
  return {k:strip_known(v,known) for k,v in obj.items()}
 if isinstance(obj,list): return [strip_known(x,known) for x in obj]
 return obj

# --- Push v11: FCM HTTP v1 si Pablo configura su Firebase en Render ---
# Variables solo en Render Environment: FCM_PROJECT_ID y
# FCM_SERVICE_ACCOUNT_JSON (JSON completo de la cuenta de servicio).
# Sin eso, el aviso con app cerrada lo hace el servicio Android de la APK
# (sondeo ligero en segundo plano); no se afirma push FCM hasta probarlo.
_FCM_TOKEN={"value":"","exp":0}
_FCM_SECRET_FILE="/etc/secrets/firebase-service-account.json"
def _fcm_service_account_info():
 # v27: credencial desde env FCM_SERVICE_ACCOUNT_JSON o Render Secret File
 # /etc/secrets/firebase-service-account.json. Nunca se registra su contenido.
 try:
  raw=os.environ.get("FCM_SERVICE_ACCOUNT_JSON","").strip()
  if not raw and os.path.isfile(_FCM_SECRET_FILE):
   with open(_FCM_SECRET_FILE,"r",encoding="utf-8") as f: raw=f.read().strip()
  info=json.loads(raw or "{}")
  return info if isinstance(info,dict) else {}
 except Exception: return {}
def fcm_configured():
 # Solo true si proyecto Y secreto válido (env o Secret File). Con solo
 # FCM_PROJECT_ID es false; no se finge envío FCM.
 if not os.environ.get("FCM_PROJECT_ID","").strip(): return False
 info=_fcm_service_account_info()
 return bool(info.get("client_email") and info.get("private_key"))
def _fcm_access_token():
 if _FCM_TOKEN["value"] and _FCM_TOKEN["exp"]>time.time()+60: return _FCM_TOKEN["value"]
 try:
  from google.oauth2 import service_account
  from google.auth.transport.requests import Request as _GRequest
  info=_fcm_service_account_info()
  creds=service_account.Credentials.from_service_account_info(info,scopes=["https://www.googleapis.com/auth/firebase.messaging"])
  creds.refresh(_GRequest()); _FCM_TOKEN["value"]=creds.token; _FCM_TOKEN["exp"]=time.time()+3000
  return creds.token
 except Exception: return ""
def fcm_send(device_token,title,body,data):
 project=os.environ.get("FCM_PROJECT_ID","").strip(); access=_fcm_access_token()
 if not project or not access: return False
 payload={"message":{"token":device_token,"notification":{"title":title,"body":body},
  "data":{str(k):str(v) for k,v in (data or {}).items()},
  "android":{"priority":"high","notification":{"channel_id":"monstruito_mensajes" if str((data or {}).get("kind",""))=="messages" else "monstruito_avisos"}}}}
 req=urllib.request.Request(f"https://fcm.googleapis.com/v1/projects/{project}/messages:send",
  data=json.dumps(payload).encode(),headers={"Authorization":"Bearer "+access,"Content-Type":"application/json"},method="POST")
 try:
  with urllib.request.urlopen(req,timeout=10) as r: return 200<=r.status<300
 except Exception: return False
def push_worker():
 while True:
  try:
   if fcm_configured():
    c=db(); rows=c.execute("SELECT id,uid,title,body,kind,data FROM push_outbox WHERE sent=0 ORDER BY id LIMIT 50").fetchall()
    for row in rows:
     toks=[r[0] for r in c.execute("SELECT token FROM push_tokens WHERE uid=?",(row[1],)).fetchall()]
     ok=False
     for tok in toks:
      try: data=json.loads(row[5] or "{}")
      except Exception: data={}
      if fcm_send(tok,row[2],row[3],data): ok=True
     # Sin token FCM se marca enviado para no acumular; el servicio Android
     # de la APK lee las notificaciones por su cuenta.
     c.execute("UPDATE push_outbox SET sent=1 WHERE id=?",(row[0],))
    c.commit(); c.close()
  except Exception: pass
  time.sleep(5)

def send_email(to,subject,body):
 host=os.environ.get("SMTP_HOST","").strip()
 if not host: return False
 try:
  import smtplib
  from email.message import EmailMessage
  msg=EmailMessage(); msg["From"]=os.environ.get("SMTP_FROM","monstruito@localhost"); msg["To"]=to; msg["Subject"]=subject; msg.set_content(body)
  port=int(os.environ.get("SMTP_PORT","587"))
  with smtplib.SMTP(host,port,timeout=15) as srv:
   srv.starttls()
   if os.environ.get("SMTP_USER"): srv.login(os.environ["SMTP_USER"],os.environ.get("SMTP_PASS",""))
   srv.send_message(msg)
  return True
 except Exception: return False

# --- Login social real (Google/Facebook/GitHub) v32 ---
# OAuth 2.0 authorization-code + PKCE en el servidor. Los botones solo se
# muestran si el proveedor tiene credenciales en Render Environment; sin
# credenciales no hay botón falso. El cliente nunca recibe secretos ni
# tokens del proveedor: recibe un código Monstruito de un solo uso (5 min).
OAUTH_PROVIDERS={
 "google":{"id_env":"GOOGLE_CLIENT_ID","secret_env":"GOOGLE_CLIENT_SECRET",
  "auth":"https://accounts.google.com/o/oauth2/v2/auth",
  "token":"https://oauth2.googleapis.com/token","scope":"openid email profile"},
 "facebook":{"id_env":"FACEBOOK_APP_ID","secret_env":"FACEBOOK_APP_SECRET",
  "auth":"https://www.facebook.com/v21.0/dialog/oauth",
  "token":"https://graph.facebook.com/v21.0/oauth/access_token","scope":"email,public_profile"},
 "github":{"id_env":"GITHUB_CLIENT_ID","secret_env":"GITHUB_CLIENT_SECRET",
  "auth":"https://github.com/login/oauth/authorize",
  "token":"https://github.com/login/oauth/access_token","scope":"read:user user:email"},
}
def oauth_creds(provider):
 cfg=OAUTH_PROVIDERS.get(provider)
 if not cfg: return "",""
 return _env(cfg["id_env"]),_env(cfg["secret_env"])
def oauth_configured():
 return {k:bool(oauth_creds(k)[0] and oauth_creds(k)[1]) for k in OAUTH_PROVIDERS}
def oauth_public_base(host=""):
 base=_env("PUBLIC_BASE_URL").rstrip("/")
 if base: return base
 if host.startswith(("127.0.0.1","localhost")): return "http://"+host
 return "https://forti-pablo.onrender.com"
def _http_json(url,data=None,headers=None,method=None):
 body=None; h={"Accept":"application/json","User-Agent":"Monstruito/32"}
 if headers: h.update(headers)
 if data is not None:
  body=urlencode(data).encode(); h["Content-Type"]="application/x-www-form-urlencoded"
 req=urllib.request.Request(url,data=body,headers=h,method=method or ("POST" if body else "GET"))
 with urllib.request.urlopen(req,timeout=20) as r:
  return json.loads(r.read().decode() or "{}")
def oauth_profile(provider,code,verifier,redirect_uri):
 cid,secret=oauth_creds(provider); cfg=OAUTH_PROVIDERS[provider]
 tok=_http_json(cfg["token"],{"client_id":cid,"client_secret":secret,"code":code,
  "redirect_uri":redirect_uri,"grant_type":"authorization_code","code_verifier":verifier})
 access=str(tok.get("access_token") or "")
 if not access: raise ValueError("El proveedor no devolvió acceso")
 if provider=="google":
  # Verificar firma/audiencia/emisor del id_token si viene (google-auth ya
  # está para FCM); además userinfo por TLS con el access_token.
  idt=str(tok.get("id_token") or "")
  if idt:
   from google.oauth2 import id_token as _gid
   from google.auth.transport import requests as _greq
   claims=_gid.verify_oauth2_token(idt,_greq.Request(),cid)
   if claims.get("iss") not in ("accounts.google.com","https://accounts.google.com"):
    raise ValueError("Token de Google no válido")
  u=_http_json("https://openidconnect.googleapis.com/v1/userinfo",headers={"Authorization":"Bearer "+access})
  return {"uid":str(u.get("sub") or ""),"email":str(u.get("email") or "").lower(),
          "email_verified":bool(u.get("email_verified")),"name":str(u.get("name") or "Persona de Monstruito")}
 if provider=="facebook":
  # debug_token con app token: el token debe ser de ESTA app y válido.
  dbg=_http_json("https://graph.facebook.com/v21.0/debug_token?"+urlencode(
   {"input_token":access,"access_token":cid+"|"+secret}))
  d=dbg.get("data") or {}
  if not d.get("is_valid") or str(d.get("app_id"))!=str(cid):
   raise ValueError("Token de Facebook no válido")
  u=_http_json("https://graph.facebook.com/v21.0/me?"+urlencode(
   {"fields":"id,name,email","access_token":access}))
  if str(u.get("id"))!=str(d.get("user_id")): raise ValueError("Token de Facebook no válido")
  # Facebook no expone email_verified: no se enlaza por correo a una cuenta
  # existente (evita apropiación); sí crea cuenta nueva si el correo es libre.
  return {"uid":str(u.get("id") or ""),"email":str(u.get("email") or "").lower(),
          "email_verified":False,"name":str(u.get("name") or "Persona de Monstruito")}
 # GitHub
 u=_http_json("https://api.github.com/user",headers={"Authorization":"Bearer "+access})
 email=""; verified=False
 try:
  emails=_http_json("https://api.github.com/user/emails",headers={"Authorization":"Bearer "+access})
  if isinstance(emails,list):
   pick=next((e for e in emails if e.get("primary") and e.get("verified")),None) or \
        next((e for e in emails if e.get("verified")),None)
   if pick: email=str(pick.get("email") or "").lower(); verified=True
 except Exception: pass
 if not email and u.get("email"): email=str(u["email"]).lower()
 return {"uid":str(u.get("id") or ""),"email":email,"email_verified":verified,
         "name":str(u.get("name") or u.get("login") or "Persona de Monstruito")}
def oauth_login_or_create(c,provider,prof,age_ok):
 puid=str(prof.get("uid") or "")
 if not puid: raise ValueError("El proveedor no devolvió tu identidad")
 r=c.execute("SELECT uid FROM social_accounts WHERE provider=? AND provider_uid=?",(provider,puid)).fetchone()
 if r:
  uid=r[0]; c.execute("UPDATE users SET last_seen=? WHERE id=?",(int(time.time()*1000),uid)); return uid,False
 email=str(prof.get("email") or "").strip().lower()[:120]
 existing=c.execute("SELECT id FROM users WHERE email=?",(email,)).fetchone() if email else None
 if existing and prof.get("email_verified"):
  uid=existing[0]
  c.execute("INSERT INTO social_accounts(provider,provider_uid,uid,email,ts) VALUES(?,?,?,?,?)",
            (provider,puid,uid,email,int(time.time()*1000)))
  c.execute("UPDATE users SET last_seen=?,email_verified=1 WHERE id=?",(int(time.time()*1000),uid))
  return uid,False
 if existing:
  raise ValueError("Ese correo ya tiene una cuenta Monstruito. Entra con tu contraseña; por seguridad no enlazamos solo por el correo de "+provider+".")
 if not age_ok:
  raise ValueError("Debes declarar que tienes 14 años o más para crear una cuenta")
 if not email or "@" not in email:
  email=f"{provider}.{hashlib.sha256(puid.encode()).hexdigest()[:24]}@social.monstruito.local"
 name=str(prof.get("name") or "Persona de Monstruito").strip()[:80] or "Persona de Monstruito"
 salt=secrets.token_hex(16); random_pw=secrets.token_urlsafe(32)
 cur=c.execute("INSERT INTO users(name,email,salt,hash,bio,city,country,ts,email_verified) VALUES(?,?,?,?,?,?,?,?,?)",
  (name,email,salt,pw(salt,random_pw),"","","ES",int(time.time()*1000),1 if prof.get("email_verified") else 0))
 uid=cur.lastrowid
 c.execute("INSERT INTO albums(uid,title,ts) VALUES(?,?,?)",(uid,"Mis fotos",int(time.time()*1000)))
 c.execute("INSERT INTO social_accounts(provider,provider_uid,uid,email,ts) VALUES(?,?,?,?,?)",
           (provider,puid,uid,email,int(time.time()*1000)))
 recovery="MONSTRUITO-"+"-".join(secrets.token_hex(2).upper() for _ in range(3))
 c.execute("UPDATE users SET recovery_hash=?,last_seen=? WHERE id=?",
           (hashlib.sha256(recovery.encode()).hexdigest(),int(time.time()*1000),uid))
 return uid,True
class H(BaseHTTPRequestHandler):
 protocol_version="HTTP/1.1"  # keep-alive: no abrir conexión TCP/TLS por sondeo
 disable_nagle_algorithm=True
 def log_message(self,*a): pass
 def send_bytes(self,b,ctype,extra=None,pre_gz=None):
  enc=""
  if pre_gz is not None and "gzip" in (self.headers.get("Accept-Encoding") or ""):
   b=pre_gz; enc="gzip"
  elif len(b)>400 and "gzip" in (self.headers.get("Accept-Encoding") or ""):
   b=gzip.compress(b,6); enc="gzip"  # v19: JSON ya pequeño; nivel 6 ahorra datos sin CPU notable
  self.send_response(200); self.send_header("Content-Type",ctype)
  self.send_header("X-Content-Type-Options","nosniff")
  self.send_header("Referrer-Policy","no-referrer")
  self.send_header("X-Frame-Options","DENY")
  self.send_header("Permissions-Policy","camera=(self), microphone=(self), geolocation=()")
  if ctype.startswith("text/html"):
   self.send_header("Content-Security-Policy","default-src 'self' https://forti-pablo.onrender.com https://monstruito.app data: blob:; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob: https: http://127.0.0.1:* http://localhost:*; media-src 'self' data: blob: https: http://127.0.0.1:* http://localhost:*; connect-src 'self' https://forti-pablo.onrender.com https: wss: http://127.0.0.1:* http://localhost:*; frame-ancestors 'none'; base-uri 'self'; form-action 'self'")
  if enc: self.send_header("Content-Encoding",enc)
  for k,v in (extra or {}).items(): self.send_header(k,v)
  self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
 def public_base(self):
  host=self.headers.get("Host","forti-pablo.onrender.com")
  proto=self.headers.get("X-Forwarded-Proto","") or ("http" if host.startswith(("127.0.0.1","localhost")) else "https")
  return f"{proto}://{host}"
 def cors_origin(self):
  o=self.headers.get("Origin","")
  return o if o in ("https://monstruito.app","https://forti-pablo.onrender.com") or o.startswith(("http://127.0.0.1:","http://localhost:")) else ""
 def sendj(self,obj,code=200,known=None):
  obj=strip_known(resolve_photos(obj,self.public_base()),known or set())
  b=json.dumps(obj,separators=(",",":")).encode()
  if code==200:
   _co=self.cors_origin()
   _h={"Access-Control-Allow-Headers":"Content-Type,Authorization","Access-Control-Allow-Methods":"GET,POST,OPTIONS","Cache-Control":"no-store","Vary":"Origin"}
   if _co: _h["Access-Control-Allow-Origin"]=_co
   self.send_bytes(b,"application/json",_h); return
  self.send_response(code); self.send_header("Content-Type","application/json")
  _co=self.cors_origin()
  if _co: self.send_header("Access-Control-Allow-Origin",_co)
  self.send_header("X-Content-Type-Options","nosniff")
  self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
 def send_web(self):
  w=web_asset()
  if not w: return self.sendj({"error":"No encontrado"},404)
  if self.headers.get("If-None-Match")==w["etag"]:
   self.send_response(304); self.send_header("ETag",w["etag"])
   self.send_header("Cache-Control","public, max-age=60, stale-while-revalidate=86400")
   self.send_header("Content-Length","0"); self.end_headers(); return
  self.send_bytes(w["raw"],"text/html;charset=utf-8",
   {"Cache-Control":"public, max-age=60, stale-while-revalidate=86400","ETag":w["etag"],"Vary":"Accept-Encoding"},
   pre_gz=w["gz"])
 def do_OPTIONS(self): self.sendj({})
 def send_redirect(self,url):
  self.send_response(302); self.send_header("Location",url)
  self.send_header("Cache-Control","no-store"); self.send_header("Referrer-Policy","no-referrer")
  self.send_header("Content-Length","0"); self.end_headers()
 def do_GET(self):
  p=urlparse(self.path).path
  _oauth=re.fullmatch(r"/auth/(google|facebook|github)/(start|callback)",p)
  if _oauth:
   provider,phase=_oauth.groups(); cid,secret=oauth_creds(provider)
   base=oauth_public_base(self.headers.get("Host",""))
   redirect_uri=base+f"/auth/{provider}/callback"
   if not (cid and secret):
    return self.sendj({"error":"Este acceso social aún no está configurado en el servidor."},503)
   if USE_PG and not _DB_READY.is_set():
    _DB_READY.wait(8)
    if not _DB_READY.is_set(): return self.sendj({"error":"La base de datos se está despertando. Inténtalo otra vez."},503)
   qs=dict(parse_qsl(urlparse(self.path).query))
   c=db()
   try:
    if phase=="start":
     state=secrets.token_urlsafe(32); verifier=secrets.token_urlsafe(64)
     challenge=base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
     return_to="web" if qs.get("return")=="web" else "app"
     c.execute("DELETE FROM oauth_states WHERE expires<?",(int(time.time()),))
     c.execute("INSERT INTO oauth_states(state,provider,verifier,age_ok,return_to,expires) VALUES(?,?,?,?,?,?)",
      (hashlib.sha256(state.encode()).hexdigest(),provider,verifier,1 if qs.get("ageOk")=="1" else 0,return_to,int(time.time())+600))
     c.commit()
     params={"client_id":cid,"redirect_uri":redirect_uri,"response_type":"code",
      "scope":OAUTH_PROVIDERS[provider]["scope"],"state":state,
      "code_challenge":challenge,"code_challenge_method":"S256"}
     if provider=="google": params.update({"access_type":"online","prompt":"select_account"})
     return self.send_redirect(OAUTH_PROVIDERS[provider]["auth"]+"?"+urlencode(params))
    # callback
    if qs.get("error"): raise ValueError("Acceso cancelado en el proveedor")
    state=str(qs.get("state") or ""); code=str(qs.get("code") or "")
    if not state or not code: raise ValueError("Respuesta incompleta del proveedor")
    row=c.execute("SELECT provider,verifier,age_ok,return_to,expires FROM oauth_states WHERE state=?",
                  (hashlib.sha256(state.encode()).hexdigest(),)).fetchone()
    c.execute("DELETE FROM oauth_states WHERE state=?",(hashlib.sha256(state.encode()).hexdigest(),))
    if not row or row[0]!=provider or int(row[4] or 0)<int(time.time()):
     c.commit(); raise ValueError("La sesión de acceso caducó. Inténtalo otra vez.")
    prof=oauth_profile(provider,code,row[1],redirect_uri)
    uid,_created=oauth_login_or_create(c,provider,prof,bool(row[2]))
    one=secrets.token_urlsafe(32)
    c.execute("DELETE FROM oauth_codes WHERE expires<?",(int(time.time()),))
    c.execute("INSERT INTO oauth_codes(code,uid,expires) VALUES(?,?,?)",
              (hashlib.sha256(one.encode()).hexdigest(),uid,int(time.time())+300))
    c.commit()
    if row[3]=="web": return self.send_redirect(base+"/?social="+quote(one))
    return self.send_redirect("monstruito://auth?code="+quote(one))
   except ValueError as e:
    try: c.rollback()
    except Exception: pass
    return self.sendj({"error":str(e)},400)
   except Exception:
    traceback.print_exc()
    try: c.rollback()
    except Exception: pass
    return self.sendj({"error":"No se pudo completar el acceso social. Inténtalo otra vez."},502)
   finally:
    try: c.close()
    except Exception: pass
  if p in ("/","/index.html"):
   self.send_web()
  elif p=="/manifest.webmanifest":
   self.send_bytes(json.dumps({"name":"Monstruito","short_name":"Monstruito","start_url":"/","scope":"/",
    "display":"standalone","background_color":"#070812","theme_color":"#070812",
    "icons":[{"src":"/monstruito.webp","sizes":"256x256","type":"image/webp","purpose":"any"}]}).encode(),
    "application/manifest+json",{"Cache-Control":"public, max-age=86400"})
  elif p=="/monstruito.webp":
   mp=os.path.join(os.path.dirname(__file__),"monstruito.webp")
   if os.path.exists(mp): self.send_bytes(open(mp,'rb').read(),"image/webp",{"Cache-Control":"public, max-age=31536000, immutable"})
   else: self.sendj({"error":"No encontrado"},404)
  elif p=="/sw.js":
   self.send_bytes(b"self.addEventListener('install',e=>self.skipWaiting());self.addEventListener('activate',e=>e.waitUntil(clients.claim()));self.addEventListener('fetch',e=>{if(e.request.method!=='GET')return;const u=new URL(e.request.url);if(u.pathname==='/'||u.pathname==='/index.html'||u.pathname==='/monstruito.webp'){e.respondWith(caches.open('monstruito-v21').then(async c=>{const hit=await c.match(e.request);const net=fetch(e.request).then(r=>{if(r.ok)c.put(e.request,r.clone());return r}).catch(()=>hit);return hit||net}))}});","application/javascript",{"Cache-Control":"public, max-age=3600"})
  elif p=="/health":
   _st=_db_state(); self.sendj({"ok":True,"service":"monstruito","version":32,"socialLogin":oauth_configured(),"boot30":True,"audit31":True,"perf31":True,"loginFix32":True,"boot33":True,"fcmClient":True,"darkPremium":True,"profileEdit":True,"profileCover":True,"gallery":True,"cloudMessages":True,"cartas":True,"security26":True,"mute":True,"postPrivacy":True,"capsules":True,"memories":True,"pwa":True,"dbIpv4":True,"poolerFix":True,"authFirst":True,"dbReady":_st["ready"],"dbState":"ready" if _st["ready"] else "waking","degraded":not _st["ready"],"bootFix":True,"mascot":True,"modernMobile":True,"optimized":True,"smoothScroll":True,"dbRetry":True,"chat":True,"game":False,"poker":True,"fast":True,"longpoll":True,"persistent":USE_PG,"db":"postgres" if USE_PG else "sqlite","photo_storage":"r2" if USE_S3 else "db","videos":True,"reactions":True,"stories":True,"groups":True,"calls":True,"live":True,"livePreview":True,"liveGuests":True,"liveMaxViewers":LIVE_MAX_VIEWERS,"perf19":True,"connFix":True,"bootFix":True,"mediaUrls":True,"mediaThumbs":True,"voice":True,"attachments":True,"typing":True,"offlineCache":True,"chatReactions":True,"invites":True,"privacy":True,"notifPrefs":True,"exportData":True,"deleteAccount":True,"moderation":True,"qr":bool(segno),"push":True,"pushFcm":fcm_configured(),"pushService":True,"recovery":True,"polls":True,"events":True,"support":True,"stickers":True,"languages":["es","es-MX","en"],"zombie":False,"pokerChat":True,"pokerVoice":True,"leaderboards":True,"badges":True,"frames":True,"rooms":list(ROOMS)})
  elif p.startswith("/invite/") or p=="/qr":
   # v11 invitación: /invite/CODIGO sirve la app (registro directo con código)
   # y /qr?code=CODIGO devuelve QR SVG del enlace, sin servicios externos.
   from urllib.parse import parse_qs
   if p=="/qr":
    code=(parse_qs(urlparse(self.path).query).get("code",[""])[0] or "").strip().upper()[:32]
    if not re.fullmatch(r"[A-Z0-9-]{4,32}",code or ""): return self.sendj({"error":"Código no válido"},400)
    if not segno: return self.sendj({"error":"QR no disponible en este servidor"},503)
    url=self.public_base()+"/invite/"+code
    buf=io.BytesIO(); segno.make(url,error="m").save(buf,kind="svg",scale=6,border=2,dark="#2a1060",light="#ffffff")
    self.send_bytes(buf.getvalue(),"image/svg+xml",{"Cache-Control":"public, max-age=86400"})
   else:
    self.send_web()
  elif p.startswith("/media/"):
   # v19: blob por hash con URL firmada, ETag/304, miniatura y Range.
   from urllib.parse import parse_qs as _pqm
   h=p[len("/media/"):]
   q=_pqm(urlparse(self.path).query)
   try: exp=int((q.get("exp",["0"])[0] or 0))
   except Exception: exp=0
   sig=(q.get("sig",[""])[0] or "")
   want=hmac.new(_media_secret(),f"{h}.{exp}".encode(),hashlib.sha256).hexdigest()[:32] if _MEDIA_RE.match(h) else ""
   if not want or exp<int(time.time()) or not hmac.compare_digest(sig,want):
    return self.sendj({"error":"Archivo no encontrado"},404)
   try: _w=int((q.get("w",["0"])[0] or 0))
   except Exception: _w=0
   _w=_w if 80<=_w<=800 else 0
   etag='"'+h+("-w"+str(_w) if _w else "")+'"'
   if self.headers.get("If-None-Match")==etag:
    self.send_response(304); self.send_header("ETag",etag)
    self.send_header("Cache-Control","public, max-age=31536000, immutable")
    self.send_header("Content-Length","0"); self.end_headers(); return
   c=db()
   try: row=c.execute("SELECT mime,data FROM media_blobs WHERE hash=?",(h,)).fetchone()
   finally: c.close()
   if not row: return self.sendj({"error":"Archivo no encontrado"},404)
   ctype=row[0] or "application/octet-stream"; b=bytes(row[1])
   if _w and ctype.startswith("image/") and Image is not None:
    ck=(h,_w); cached=_THUMB_CACHE.get(ck)
    if cached: b=cached
    else:
     try:
      _img=Image.open(io.BytesIO(b)); _img.thumbnail((_w,_w)); _buf=io.BytesIO()
      _img.convert("RGB").save(_buf,"JPEG",quality=72,optimize=True); b=_buf.getvalue(); ctype="image/jpeg"
      if len(_THUMB_CACHE)>128: _THUMB_CACHE.clear()
      _THUMB_CACHE[ck]=b
     except Exception: pass
   disp="attachment" if ctype in ("application/pdf","text/plain","application/zip") or "officedocument" in ctype or ctype.startswith("application/msword") else "inline"
   start,end,code=0,len(b)-1,200
   rng=self.headers.get("Range",""); m=re.match(r"^bytes=(\d*)-(\d*)$",rng.strip()) if rng else None
   if m and (m.group(1) or m.group(2)):
    if m.group(1): start=int(m.group(1)); end=int(m.group(2)) if m.group(2) else len(b)-1
    else: start=max(0,len(b)-int(m.group(2)))
    end=min(end,len(b)-1)
    if start>end or start>=len(b): return self.sendj({"error":"Rango no válido"},416)
    code=206
   chunk=b[start:end+1]
   self.send_response(code); self.send_header("Content-Type",ctype)
   self.send_header("Content-Disposition",disp); self.send_header("X-Content-Type-Options","nosniff")
   self.send_header("Accept-Ranges","bytes"); self.send_header("ETag",etag)
   if code==206: self.send_header("Content-Range",f"bytes {start}-{end}/{len(b)}")
   self.send_header("Cache-Control","public, max-age=31536000, immutable")
   self.send_header("Content-Length",str(len(chunk))); self.end_headers(); self.wfile.write(chunk)
  elif p.startswith(("/photo/","/video/","/file/")) and USE_S3:
   # Sirve el objeto del bucket con tipo seguro; Range para vídeo/audio.
   if p.startswith("/photo/"):
    key=p[len("/photo/"):]; ok=bool(_PHOTO_KEY_RE.match(key)); ctype="image/jpeg"; disp="inline"; cache="public, max-age=31536000, immutable"
   elif p.startswith("/video/"):
    key=p[len("/video/"):]; m=_VIDEO_KEY_RE.match(key); ok=bool(m)
    ctype="video/"+m.group(1) if m else "application/octet-stream"; disp="inline"; cache="public, max-age=31536000, immutable"
   else:
    key=p[len("/file/"):]; m=_FILE_KEY_RE.match(key); ok=bool(m)
    ext=m.group(1) if m else ""; ctype=FILE_MIME_BY_EXT.get(ext,"application/octet-stream")
    # Documentos como descarga; audio/vídeo/imagen en línea. Nombre genérico.
    disp=("attachment" if ext in ("pdf","txt","doc","docx","xls","xlsx","ppt","pptx","zip") else "inline")+f'; filename="monstruito.{ext}"'
    cache="private, max-age=3600"
   if not ok: return self.sendj({"error":"Archivo no encontrado"},404)
   try: b=s3_get(key)
   except Exception: return self.sendj({"error":"Archivo no encontrado"},404)
   # Miniatura opcional ?w=480 para listas rápidas (caché inmutable en cliente)
   try:
    from urllib.parse import parse_qs as _pq
    _w=int((_pq(urlparse(self.path).query).get("w",["0"])[0] or 0))
   except Exception: _w=0
   if _w and 80<=_w<=800 and p.startswith("/photo/") and Image is not None:
    try:
     _img=Image.open(io.BytesIO(b)); _img.thumbnail((_w,_w)); _buf=io.BytesIO()
     _img.convert("RGB").save(_buf,"JPEG",quality=72,optimize=True); b=_buf.getvalue()
    except Exception: pass
   start,end,code=0,len(b)-1,200
   rng=self.headers.get("Range","")
   m=re.match(r"^bytes=(\d*)-(\d*)$",rng.strip()) if rng else None
   if m and (m.group(1) or m.group(2)):
    if m.group(1): start=int(m.group(1)); end=int(m.group(2)) if m.group(2) else len(b)-1
    else: start=max(0,len(b)-int(m.group(2)))
    end=min(end,len(b)-1)
    if start>end or start>=len(b): return self.sendj({"error":"Rango no válido"},416)
    code=206
   chunk=b[start:end+1]
   self.send_response(code); self.send_header("Content-Type",ctype)
   self.send_header("Content-Disposition",disp)
   self.send_header("X-Content-Type-Options","nosniff")
   self.send_header("Accept-Ranges","bytes")
   if code==206: self.send_header("Content-Range",f"bytes {start}-{end}/{len(b)}")
   self.send_header("Cache-Control",cache)
   self.send_header("Content-Length",str(len(chunk))); self.end_headers(); self.wfile.write(chunk)
  else: self.sendj({"error":"No encontrado"},404)
 def do_POST(self):
  a=""; c=None
  try:
   n=int(self.headers.get("Content-Length",0))
   if n>3500000: return self.sendj({"error":"Archivo demasiado grande: vídeo o adjunto máximo unos 2,4 MB"},413)
   d=json.loads(self.rfile.read(n) or b"{}"); a=d.get("action","")
   _ip=(self.headers.get("X-Forwarded-For","").split(",")[0].strip() or self.client_address[0])
   _login_key=f"login:{_ip}:{str(d.get('email','')).strip().lower()[:80]}"
   if a=="login" and not rate_peek(_login_key,10,600):
    return self.sendj({"error":"Demasiados intentos fallidos. Espera unos minutos y vuelve a intentarlo, o recupera tu contraseña."},429)
   _rl={"register":(f"register:{_ip}",5,3600),
        "resetPassword":(f"reset:{_ip}",5,3600)}.get(a)
   if _rl and not rate_ok(*_rl):
    return self.sendj({"error":"Demasiados intentos. Espera unos minutos y vuelve a intentarlo."},429)
   # v21: si Neon aún despierta, esperar acotado (8 s) a que el supervisor
   # termine init; si no, 503 en español sin haber ejecutado nada, para que
   # el cliente reintente entero sin riesgo de duplicar.
   if USE_PG and not _DB_READY.is_set():
    _DB_READY.wait(8)
    if not _DB_READY.is_set():
     return self.sendj({"error":"La base de datos se está despertando, reintentando…","retry":True,"dbWaking":True},503)
   c=_LazyDb(); me=None; pending_deletes=[]; pending_events=[]; known=set(int(x) for x in (d.get('knownPhotos') or []) if str(x).isdigit())
   tok=(self.headers.get("Authorization","").replace("Bearer ","") or d.get("token",""))
   if tok: me=token_uid(c,tok)
   if me and a in ("chatSend","sendMsg") and not rate_ok(f"msg:{me}",40,60):
    return self.sendj({"error":"Vas muy rápido escribiendo. Espera un minuto."},429)
   if me and a in ("createPost","createStory","addPhoto") and not rate_ok(f"up:{me}",30,600):
    return self.sendj({"error":"Demasiadas subidas seguidas. Espera unos minutos."},429)
   def need():
    if not me: raise AuthRequired("Inicia sesión")
   if me and a not in ("callPoll","gameState","gameMove","zombieState","zombieMove","pokerState","pokerVoicePoll","livePoll","liveState","typing"):
    _now=time.time()
    if _now-LAST_SEEN_WRITE.get(me,0)>60:  # v14 throttle 60 s
     LAST_SEEN_WRITE[me]=_now
     c.execute("UPDATE users SET last_seen=? WHERE id=?",(int(_now*1000),me))
   def add_online(x):
    x["lastSeen"]=int(x.pop("last_seen",0) or 0)
    x["online"]=bool(x["lastSeen"] and int(time.time()*1000)-x["lastSeen"]<90000)
    return x
   def blocked_between(other):
    return bool(c.execute("SELECT 1 FROM blocks WHERE (a=? AND b=?) OR (a=? AND b=?)",(me,other,other,me)).fetchone())
   def add_msg_reactions(kind,msgs):
    # Una sola consulta para toda la página (sin N+1).
    for m in msgs: m["reactions"]={}; m["myReaction"]=None
    if not msgs: return msgs
    ids=[m["id"] for m in msgs]; ph=",".join("?"*len(ids))
    by_id={m["id"]:m for m in msgs}
    for row in c.execute(f"SELECT target,uid,reaction FROM msg_reactions WHERE kind=? AND target IN ({ph})",[kind]+ids).fetchall():
     m=by_id.get(row[0])
     if m is not None:
      m["reactions"][row[2]]=m["reactions"].get(row[2],0)+1
      if row[1]==me: m["myReaction"]=row[2]
    return msgs
   def reply_fields(original):
    # original: (text,attach_kind) o None; texto citado recortado por servidor.
    if not original: return ""
    label={"voice":"🎙️ Nota de voz","image":"🖼️ Foto","video":"🎬 Vídeo","file":"📎 Archivo"}.get(original[1],"")
    return (original[0] or label)[:200]
   # v9 long-polling: si no hay nada nuevo, esperar en memoria (sin tocar DB)
   # hasta que chatSend/sendMsg despierte, máx 20 s. Sin conexión DB retenida.
   if me and d.get("wait") and a in ("chatHistory","messages"):
    since0=int(d.get("since") or 0)
    if True:  # también con since=0 (sala vacía): esperar al primer mensaje
     if a=="chatHistory":
      room0=clean_room(d.get("room")); key=f"chat:{room0}"
      has=c.execute("SELECT 1 FROM chat_msgs WHERE room=? AND id>? LIMIT 1",(room0,since0)).fetchone()
     else:
      uid0=int(d.get("uid") or 0); key=dm_key(me,uid0)
      has=c.execute("SELECT 1 FROM msgs WHERE id>? AND ((frm=? AND tou=?) OR (frm=? AND tou=?)) LIMIT 1",(since0,me,uid0,uid0,me)).fetchone()
     if not has:
      c.commit(); c.close(); wait_event(key,20); c=db()
   if me and d.get("wait") and a=="callPoll":
    with CALL_LOCK: _has=bool(CALL_EVENTS.get(me))
    if not _has: wait_event(f"call:{me}",20)
   def counts(kind,tid):
    # v10: likes/comentarios/liked de siempre + reactions/myReaction/shares/saved.
    # kind=video se normaliza a su publicación (el vídeo vive en posts).
    ck=canon_kind(kind)
    reactions={r:0 for r in REACTION_TYPES}
    for row in c.execute("SELECT reaction,COUNT(*) FROM reactions WHERE kind=? AND target=? GROUP BY reaction",(ck,tid)).fetchall():
     if row[0] in reactions: reactions[row[0]]=row[1]
    my_reaction=None
    if me:
     r=c.execute("SELECT reaction FROM reactions WHERE kind=? AND target=? AND uid=?",(ck,tid,me)).fetchone()
     if r: my_reaction=r[0]
    if ck=="post":
     ncomments=c.execute("SELECT COUNT(*) FROM comments WHERE kind IN ('post','video') AND target=?",(tid,)).fetchone()[0]
     nshares=c.execute("SELECT COUNT(*) FROM posts WHERE shared_target=? AND shared_kind IN ('post','video')",(tid,)).fetchone()[0]
    else:
     ncomments=c.execute("SELECT COUNT(*) FROM comments WHERE kind=? AND target=?",(ck,tid)).fetchone()[0]
     nshares=c.execute("SELECT COUNT(*) FROM posts WHERE shared_target=? AND shared_kind='photo'",(tid,)).fetchone()[0]
    saved=bool(me and c.execute("SELECT 1 FROM saved WHERE uid=? AND kind=? AND target=?",(me,ck,tid)).fetchone())
    return reactions["like"],ncomments,my_reaction=="like",reactions,my_reaction,nshares,saved
   def enrich(kind,r):
    x=dict(r)
    x["likes"],x["comments"],x["liked"],x["reactions"],x["myReaction"],x["shares"],x["saved"]=counts(kind,r["id"])
    return x
   def enrich_many(kind,rows):
    # v15 (base v14): contadores de toda la página en 4 consultas (antes ~5 por publicación:
    # un tablón de 25 hacía >100 viajes a Neon y era lo que más tardaba).
    rows=[dict(r) for r in rows]
    if not rows: return rows
    ck=canon_kind(kind); ids=[r["id"] for r in rows]; ph=",".join("?"*len(ids))
    react={i:{t:0 for t in REACTION_TYPES} for i in ids}; mine={}
    for row in c.execute(f"SELECT target,reaction,COUNT(*) FROM reactions WHERE kind=? AND target IN ({ph}) GROUP BY target,reaction",[ck]+ids).fetchall():
     if row[0] in react and row[1] in react[row[0]]: react[row[0]][row[1]]=row[2]
    if me:
     for row in c.execute(f"SELECT target,reaction FROM reactions WHERE kind=? AND uid=? AND target IN ({ph})",[ck,me]+ids).fetchall(): mine[row[0]]=row[1]
    kinds="('post','video')" if ck=="post" else "(?)"; kpar=[] if ck=="post" else [ck]
    ncom={i:0 for i in ids}
    for row in c.execute(f"SELECT target,COUNT(*) FROM comments WHERE kind IN {kinds} AND target IN ({ph}) GROUP BY target",kpar+ids).fetchall():
     if row[0] in ncom: ncom[row[0]]=row[1]
    nsh={i:0 for i in ids}
    for row in c.execute(f"SELECT shared_target,COUNT(*) FROM posts WHERE shared_kind IN {kinds} AND shared_target IN ({ph}) GROUP BY shared_target",kpar+ids).fetchall():
     if row[0] in nsh: nsh[row[0]]=row[1]
    saved=set()
    if me:
     for row in c.execute(f"SELECT target FROM saved WHERE kind IN {kinds} AND uid=? AND target IN ({ph})",kpar+[me]+ids).fetchall(): saved.add(row[0])
    for x in rows:
     x["reactions"]=react[x["id"]]; x["likes"]=react[x["id"]]["like"]
     x["comments"]=ncom[x["id"]]; x["myReaction"]=mine.get(x["id"])
     x["liked"]=mine.get(x["id"])=="like"; x["shares"]=nsh[x["id"]]; x["saved"]=x["id"] in saved
    return rows
   def target_owner(kind,tid):
    ck=canon_kind(kind); tbl="posts" if ck=="post" else "photos"
    r=c.execute(f"SELECT uid{',video' if kind=='video' else ''} FROM {tbl} WHERE id=?",(tid,)).fetchone()
    if not r: raise ValueError("Publicación no encontrada" if ck=="post" else "Foto no encontrada")
    if kind=="video" and not r[1]: raise ValueError("Esa publicación no tiene vídeo")
    return r[0]
   def do_react(kind,tid,reaction):
    owner=target_owner(kind,tid); ck=canon_kind(kind)
    cur=c.execute("SELECT reaction FROM reactions WHERE kind=? AND target=? AND uid=?",(ck,tid,me)).fetchone()
    if cur and cur[0]==reaction:  # misma reacción: se quita (toggle)
     c.execute("DELETE FROM reactions WHERE kind=? AND target=? AND uid=?",(ck,tid,me))
     c.execute("DELETE FROM likes WHERE kind=? AND target=? AND uid=?",(ck,tid,me))
     return None
    if cur: c.execute("UPDATE reactions SET reaction=?,ts=? WHERE kind=? AND target=? AND uid=?",(reaction,int(time.time()*1000),ck,tid,me))
    else: c.execute("INSERT INTO reactions(kind,target,uid,reaction,ts) VALUES(?,?,?,?,?)",(ck,tid,me,reaction,int(time.time()*1000)))
    if reaction=="like": c.execute("INSERT OR IGNORE INTO likes VALUES(?,?,?)",(ck,tid,me))
    else: c.execute("DELETE FROM likes WHERE kind=? AND target=? AND uid=?",(ck,tid,me))
    what={"post":"publicación","photo":"foto","video":"vídeo"}[kind]
    verb={"like":"le ha gustado tu","love":"le ha encantado tu","laugh":"se ha reído con tu",
          "wow":"se ha sorprendido con tu","sad":"le ha entristecido tu","angry":"se ha enfadado con tu"}[reaction]
    notify(c,owner,me,f"{verb} {what}","reactions")
    return reaction
   def group_dict(r,with_members=False):
    # v19: la lista de grupos no trae miembros (antes 1 consulta y hasta
    # 100 fotos por grupo); solo el detalle los incluye, máximo 30.
    x=dict(r); x["joined"]=bool(x.get("joined")); x["members"]=int(x.get("members") or 0)
    x["memberCount"]=x["members"]
    if with_members:
     x["membersList"]=[dict(m) for m in c.execute("SELECT u.id,u.name,u.photo FROM group_members gm JOIN users u ON u.id=gm.uid WHERE gm.group_id=? ORDER BY gm.ts LIMIT 30",(x["id"],)).fetchall()]
    return x
   def group_row(gid):
    r=c.execute("SELECT g.*,u.name uname,u.photo uphoto,(SELECT COUNT(*) FROM group_members m WHERE m.group_id=g.id) members,EXISTS(SELECT 1 FROM group_members m2 WHERE m2.group_id=g.id AND m2.uid=?) joined FROM onda_groups g JOIN users u ON u.id=g.creator WHERE g.id=?",(me,gid)).fetchone()
    if not r: raise ValueError("Grupo no encontrado")
    return group_dict(r,with_members=True)
   out={}
   if a=="authProviders":
    out={"providers":oauth_configured()}
   elif a=="socialExchange":
    code=str(d.get("code") or "")
    if not code: raise ValueError("Código de acceso no válido")
    h=hashlib.sha256(code.encode()).hexdigest()
    r=c.execute("SELECT uid,expires FROM oauth_codes WHERE code=?",(h,)).fetchone()
    c.execute("DELETE FROM oauth_codes WHERE code=?",(h,))
    if not r or int(r[1] or 0)<int(time.time()): raise ValueError("El acceso social caducó. Inténtalo otra vez.")
    me=r[0]; t=secrets.token_urlsafe(32)
    c.execute("INSERT INTO tokens VALUES(?,?,?)",(hashlib.sha256(t.encode()).hexdigest(),me,int(time.time())))
    c.execute("UPDATE users SET last_seen=? WHERE id=?",(int(time.time()*1000),me))
    out={"token":t,"me":user_row(c,c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone())}
   elif a=="register":
    if d.get("ageOk") is False: raise ValueError("Debes declarar que tienes 14 años o más para crear una cuenta")
    name=str(d.get("name","")).strip()[:80]; email=str(d.get("email","")).strip().lower()[:120]; p=str(d.get("pass",""))
    if len(name)<2 or "@" not in email or len(p)<6: raise ValueError("Revisa nombre, correo y contraseña (mínimo 6)")
    salt=secrets.token_hex(16)
    try: cur=c.execute("INSERT INTO users(name,email,salt,hash,bio,city,country,ts) VALUES(?,?,?,?,?,?,?,?)",(name,email,salt,pw(salt,p),str(d.get("bio",""))[:300],str(d.get("city",""))[:80],clean_country(d.get("country")),int(time.time()*1000)))
    except DB_INTEGRITY_ERRORS: raise ValueError("Ese correo ya tiene cuenta")
    me=cur.lastrowid; c.execute("UPDATE users SET last_seen=? WHERE id=?",(int(time.time()*1000),me))
    inv_code=str(d.get("inviteCode","")).strip().upper()[:32]
    if inv_code:
     inv=c.execute("SELECT uid,kind,target,uses,max_uses,expires FROM invites WHERE code=?",(inv_code,)).fetchone()
     if inv and inv[0]!=me and (not inv[5] or inv[5]>int(time.time()*1000)) and (not inv[4] or inv[3]<inv[4]):
      c.execute("UPDATE invites SET uses=uses+1 WHERE code=?",(inv_code,))
      c.execute("INSERT OR IGNORE INTO follows VALUES(?,?)",(me,inv[0]))
      c.execute("INSERT OR IGNORE INTO follows VALUES(?,?)",(inv[0],me))
      if inv[1]=="group" and str(inv[2]).isdigit():
       c.execute("INSERT OR IGNORE INTO group_members(group_id,uid,ts) VALUES(?,?,?)",(int(inv[2]),me,int(time.time()*1000)))
      notify(c,inv[0],me,"se ha unido a Monstruito con tu invitación","friends")
    c.execute("INSERT INTO albums(uid,title,ts) VALUES(?,?,?)",(me,"Mis fotos",int(time.time()*1000)))
    t=secrets.token_urlsafe(32); c.execute("INSERT INTO tokens VALUES(?,?,?)",(hashlib.sha256(t.encode()).hexdigest(),me,int(time.time())))
    recovery="MONSTRUITO-"+"-".join(secrets.token_hex(2).upper() for _ in range(3))
    c.execute("UPDATE users SET recovery_hash=? WHERE id=?",(hashlib.sha256(recovery.encode()).hexdigest(),me))
    out={"token":t,"recoveryCode":recovery,"me":user_row(c,c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone())}
   elif a=="login":
    email=str(d.get("email","")).strip().lower(); r=c.execute("SELECT * FROM users WHERE email=?",(email,)).fetchone()
    _pws=pw_verify_status(r["salt"],str(d.get("pass","")),r["hash"]) if r else 0
    if not r or not _pws:
     rate_hit(_login_key); raise ValueError("Correo o contraseña incorrectos")
    me=r["id"]
    if _pws==1:
     _ns=secrets.token_hex(16); c.execute("UPDATE users SET salt=?,hash=? WHERE id=?",(_ns,pw(_ns,str(d.get("pass",""))),me))
    t=secrets.token_urlsafe(32); c.execute("INSERT INTO tokens VALUES(?,?,?)",(hashlib.sha256(t.encode()).hexdigest(),me,int(time.time())))
    c.execute("UPDATE users SET last_seen=? WHERE id=?",(int(time.time()*1000),me))
    out={"token":t,"me":user_row(c,c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone())}
   elif a=="me": need(); out={"me":user_row(c,c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone())}
   elif a=="updateProfile":
    need(); photo=d.get("photo","") or ""; cover=d.get("cover","") or ""
    if not isinstance(photo,str) or not isinstance(cover,str): raise ValueError("Foto no válida")
    row=c.execute("SELECT photo,cover FROM users WHERE id=?",(me,)).fetchone()
    cur,cur_cover=row[0] or "",row[1] or ""
    # v26: cambiar o quitar foto de perfil y portada; sin foto nueva se conserva.
    stored="" if d.get("removePhoto") else (store_photo(photo,c) if photo else cur)
    stored_cover="" if d.get("removeCover") else (store_photo(cover,c) if cover else cur_cover)
    c.execute("UPDATE users SET name=?,bio=?,city=?,status=?,photo=?,cover=?,country=? WHERE id=?",(str(d.get("name","")).strip()[:80] or "Sin nombre",str(d.get("bio",""))[:500],str(d.get("city",""))[:80],str(d.get("status",""))[:160],stored,stored_cover,clean_country(d.get("country")),me))
    if cur and cur!=stored: pending_deletes.append(cur)
    if cur_cover and cur_cover!=stored_cover: pending_deletes.append(cur_cover)
    out={"me":user_row(c,c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone())}
   elif a=="setPhotoAs":
    need(); pid=int_id(d.get("id")); kind=str(d.get("kind",""))
    if kind not in ("profile","cover"): raise ValueError("Elige foto de perfil o portada")
    r=c.execute("SELECT photo FROM photos WHERE id=? AND uid=?",(pid,me)).fetchone()
    if not r: raise ValueError("Esa foto no es tuya o ya no existe")
    col="photo" if kind=="profile" else "cover"
    cur=c.execute(f"SELECT {col} FROM users WHERE id=?",(me,)).fetchone()[0] or ""
    c.execute(f"UPDATE users SET {col}=? WHERE id=?",(r[0],me))
    if cur and cur!=r[0]: pending_deletes.append(cur)
    out={"me":user_row(c,c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone())}
   elif a=="changePass":
    need(); r=c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone()
    if not pw_verify(r["salt"],str(d.get("old","")),r["hash"]): raise ValueError("Contraseña actual incorrecta")
    if len(str(d.get("new","")))<6: raise ValueError("Mínimo 6 caracteres")
    salt=secrets.token_hex(16); c.execute("UPDATE users SET salt=?,hash=? WHERE id=?",(salt,pw(salt,str(d["new"])),me)); out={"ok":True}
   elif a in ("feed","profilePosts"):
    need(); before=int_id(d["before"]) if d.get("before") else None
    before_sql=" AND p.id<?" if before else ""; before_params=(before,) if before else ()
    if a=="feed": rows=c.execute(f"SELECT p.*,u.name uname,u.photo uphoto FROM posts p JOIN users u ON u.id=p.uid WHERE (p.uid=? OR p.uid IN(SELECT b FROM follows WHERE a=?) OR p.wall=? OR p.group_id IN(SELECT group_id FROM group_members WHERE uid=?)) AND (p.uid=? OR COALESCE(p.publish_at,0)<=?) AND p.uid NOT IN(SELECT b FROM mutes WHERE a=?) AND (p.uid=? OR COALESCE(p.visibility,'public')='public' OR (p.visibility='amigos' AND p.uid IN(SELECT b FROM follows WHERE a=?))) AND (p.uid=? OR NOT (LOWER(u.name) LIKE 'prueba %' OR LOWER(u.name)='prueba' OR LOWER(u.name) LIKE 'test %' OR LOWER(COALESCE(p.text,'')) LIKE '%prueba de persistencia forti%')){before_sql} ORDER BY p.id DESC LIMIT 10",(me,me,me,me,me,int(time.time()*1000),me,me,me,me)+before_params).fetchall()
    else: rows=c.execute(f"SELECT p.*,u.name uname,u.photo uphoto FROM posts p JOIN users u ON u.id=p.uid WHERE p.wall=? AND COALESCE(p.group_id,0)=0{before_sql} ORDER BY p.id DESC LIMIT 10",(int_id(d.get("wall") or me),)+before_params).fetchall()
    out={"posts":enrich_many("post",rows)}
   elif a=="createPost":
    need(); photo=d.get("photo","") or ""; video=d.get("video","") or ""; thumb=d.get("thumb","") or ""
    text=clean_text(d.get("text",""),2000)
    if not isinstance(photo,str) or not isinstance(video,str) or not isinstance(thumb,str): raise ValueError("Foto o vídeo no válido")
    if not text and not photo and not video: raise ValueError("Escribe algo o añade una foto o un vídeo")
    wall=int_id(d.get("wall") or me)
    if not c.execute("SELECT 1 FROM users WHERE id=?",(wall,)).fetchone(): raise ValueError("Usuario no encontrado")
    if wall!=me and not can_access(c,me,wall,"privacy_write"): raise ValueError("No puedes escribir en el tablón de esta persona")
    stored=store_photo(photo,c) if photo else ""
    stored_video=store_video(video,c) if video else ""
    stored_thumb=store_photo(thumb,c) if thumb else ""
    vis=str(d.get("visibility") or "public")
    publish_at=int(d.get("publishAt") or 0)
    if publish_at and publish_at<int(time.time()*1000): publish_at=0
    if publish_at>int(time.time()*1000)+5*365*86400000: raise ValueError("La cápsula no puede ser a más de 5 años")
    if vis not in ("public","amigos","yo"): vis="public"
    cur=c.execute("INSERT INTO posts(uid,wall,text,photo,video,thumb,ts,visibility,publish_at) VALUES(?,?,?,?,?,?,?,?,?)",(me,wall,text,stored,stored_video,stored_thumb,int(time.time()*1000),vis,publish_at))
    notify(c,wall,me,"ha escrito en tu tablón"); out={"id":cur.lastrowid}
   elif a=="deletePost":
    need(); pid=int_id(d.get("id"))
    r=c.execute("SELECT photo,video,thumb FROM posts WHERE id=? AND uid=?",(pid,me)).fetchone()
    cur=c.execute("DELETE FROM posts WHERE id=? AND uid=?",(pid,me))
    if r and cur.rowcount:
     pending_deletes.extend([r[0],r[1],r[2]])
     c.execute("DELETE FROM reactions WHERE kind IN ('post','video') AND target=?",(pid,))
     c.execute("DELETE FROM likes WHERE kind IN ('post','video') AND target=?",(pid,))
     c.execute("DELETE FROM comments WHERE kind IN ('post','video') AND target=?",(pid,))
     c.execute("DELETE FROM saved WHERE kind IN ('post','video') AND target=?",(pid,))
    out={"ok":True}
   elif a=="like":
    # El like antiguo ahora es la reacción 'like' (toggle incluido).
    need(); kind=clean_kind(d.get("kind")); tid=int_id(d.get("target"))
    active=do_react(kind,tid,"like")
    likes,ncomments,liked,reactions,my_reaction,nshares,saved=counts(kind,tid)
    out={"ok":True,"liked":liked,"likes":likes,"reactions":reactions,"myReaction":my_reaction}
   elif a=="comments":
    need(); kind=clean_kind(d.get("kind")); tid=int_id(d.get("target"))
    rows=c.execute("SELECT cm.*,u.name uname,u.photo uphoto FROM comments cm JOIN users u ON u.id=cm.uid WHERE kind=? AND target=? ORDER BY ts DESC LIMIT 100",(kind,tid)).fetchall()
    out={"comments":[dict(r) for r in reversed(rows)]}
   elif a=="addComment":
    need(); kind=clean_kind(d.get("kind")); tid=int_id(d.get("target"))
    text=clean_text(d.get("text",""),1000,required=True,label="un comentario")
    owner=target_owner(kind,tid)
    cur=c.execute("INSERT INTO comments(kind,target,uid,text,ts) VALUES(?,?,?,?,?)",(kind,tid,me,text,int(time.time()*1000)))
    notify(c,owner,me,"ha comentado tu "+{"post":"publicación","photo":"foto","video":"vídeo"}[kind],"comments")
    out={"ok":True,"id":cur.lastrowid}
   elif a=="people":
    need(); q="%"+str(d.get("q",""))+"%"; _lim=max(1,min(30,int(d.get("limit") or 30)))
    rows=c.execute(f"SELECT u.id,u.name,u.bio,u.city,u.country,u.status,u.photo,u.last_seen,EXISTS(SELECT 1 FROM follows f WHERE f.a=? AND f.b=u.id) AS following FROM users u WHERE (u.name LIKE ? OR u.city LIKE ? OR u.country LIKE ?) AND (u.id=? OR NOT (LOWER(u.name) LIKE 'prueba %' OR LOWER(u.name)='prueba' OR LOWER(u.name) LIKE 'test %')) ORDER BY u.name LIMIT {_lim}",(me,q,q,q,me)).fetchall()
    out={"people":[],"cloud":True}
    for r in rows:
     x=add_online(dict(r)); x["following"]=bool(x["following"]); out["people"].append(x)
   elif a=="profile":
    need(); uid=int(d.get("uid") or me); r=c.execute("SELECT id,name,bio,city,country,status,photo,cover,ts,last_seen,frame FROM users WHERE id=?",(uid,)).fetchone()
    if not r: raise ValueError("Usuario no encontrado")
    if not can_access(c,me,uid,"privacy_profile"): raise ValueError("Este perfil es privado")
    out={"user":add_online(dict(r)),"followers":c.execute("SELECT COUNT(*) FROM follows WHERE b=?",(uid,)).fetchone()[0],"followingCount":c.execute("SELECT COUNT(*) FROM follows WHERE a=?",(uid,)).fetchone()[0],
     "following":bool(c.execute("SELECT 1 FROM follows WHERE a=? AND b=?",(me,uid)).fetchone()),
     "friends":[dict(x) for x in c.execute("SELECT u.id,u.name,u.photo FROM follows f JOIN users u ON u.id=f.b WHERE f.a=? LIMIT 24",(uid,)).fetchall()],
     "photos":enrich_many("photo",c.execute("SELECT * FROM photos WHERE uid=? ORDER BY ts DESC LIMIT 24",(uid,)).fetchall()) if can_access(c,me,uid,"privacy_photos") else []}
   elif a=="follow":
    need(); uid=int(d["uid"])
    if uid==me: raise ValueError("No puedes seguirte a ti mismo")
    if c.execute("SELECT 1 FROM follows WHERE a=? AND b=?",(me,uid)).fetchone(): c.execute("DELETE FROM follows WHERE a=? AND b=?",(me,uid))
    else: c.execute("INSERT INTO follows VALUES(?,?)",(me,uid)); notify(c,uid,me,"te ha añadido como amigo")
    out={"ok":True}
   elif a=="albums":
    need(); uid=int(d.get("uid") or me)
    if not can_access(c,me,uid,"privacy_photos"): raise ValueError("Las fotos de esta persona son privadas")
    rows=c.execute("SELECT a.*,(SELECT COUNT(*) FROM photos p WHERE p.album=a.id) n,(SELECT photo FROM photos p WHERE p.album=a.id ORDER BY ts DESC LIMIT 1) cover FROM albums a WHERE uid=? ORDER BY ts DESC",(uid,)).fetchall()
    out={"albums":[dict(r) for r in rows]}
   elif a=="createAlbum":
    need(); title=str(d.get("title","")).strip()[:80]
    if not title: raise ValueError("Pon un nombre al álbum")
    cur=c.execute("INSERT INTO albums(uid,title,ts) VALUES(?,?,?)",(me,title,int(time.time()*1000))); out={"id":cur.lastrowid}
   elif a=="addPhoto":
    need(); photo=str(d.get("photo",""))
    if not photo: raise ValueError("Foto no válida o demasiado grande")
    stored=store_photo(photo,c)
    album=int(d.get("album") or 0)
    if not c.execute("SELECT 1 FROM albums WHERE id=? AND uid=?",(album,me)).fetchone():
     cur=c.execute("INSERT INTO albums(uid,title,ts) VALUES(?,?,?)",(me,"Mis fotos",int(time.time()*1000))); album=cur.lastrowid
    cur=c.execute("INSERT INTO photos(uid,album,caption,photo,ts) VALUES(?,?,?,?,?)",(me,album,str(d.get("caption",""))[:500],stored,int(time.time()*1000))); out={"id":cur.lastrowid,"album":album,"photo":dict(c.execute("SELECT * FROM photos WHERE id=?",(cur.lastrowid,)).fetchone())}
   elif a=="photos":
    need(); album=d.get("album"); uid=d.get("uid")
    _owner=uid
    if album and not _owner:
     _r=c.execute("SELECT uid FROM albums WHERE id=?",(album,)).fetchone(); _owner=_r[0] if _r else None
    if _owner and not can_access(c,me,int(_owner),"privacy_photos"): raise ValueError("Las fotos de esta persona son privadas")
    if album: rows=c.execute("SELECT p.*,u.name uname FROM photos p JOIN users u ON u.id=p.uid WHERE album=? ORDER BY ts DESC LIMIT 60",(album,)).fetchall()
    else: rows=c.execute("SELECT p.*,u.name uname FROM photos p JOIN users u ON u.id=p.uid WHERE p.uid=? ORDER BY ts DESC LIMIT 60",(uid or me,)).fetchall()
    out={"photos":enrich_many("photo",rows)}
   elif a=="deletePhoto":
    need(); pid=int_id(d.get("id"))
    r=c.execute("SELECT photo FROM photos WHERE id=? AND uid=?",(pid,me)).fetchone()
    if not r: raise ValueError("Esa foto no es tuya o ya no existe")
    # Si era tu foto de perfil/portada, se quita de ahí también.
    c.execute("UPDATE users SET photo='' WHERE id=? AND photo=?",(me,r[0]))
    c.execute("UPDATE users SET cover='' WHERE id=? AND cover=?",(me,r[0]))
    cur=c.execute("DELETE FROM photos WHERE id=? AND uid=?",(pid,me))
    if cur.rowcount:
     pending_deletes.append(r[0])
     c.execute("DELETE FROM reactions WHERE kind='photo' AND target=?",(pid,))
     c.execute("DELETE FROM likes WHERE kind='photo' AND target=?",(pid,))
     c.execute("DELETE FROM comments WHERE kind='photo' AND target=?",(pid,))
     c.execute("DELETE FROM saved WHERE kind='photo' AND target=?",(pid,))
    out={"ok":True,"me":user_row(c,c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone())}
   elif a=="conversations":
    # v32: consultas simples portables SQLite/Postgres. La versión con
    # JOIN+agregado devolvía 500 en producción (Postgres) aunque SQLite
    # pasaba; se fusiona en Python y se ordena por último mensaje.
    need(); rows=c.execute("SELECT id,name,photo,country,last_seen FROM users WHERE id<>? ORDER BY name LIMIT 50",(me,)).fetchall()
    agg={}
    for r in c.execute("SELECT CASE WHEN frm=? THEN tou ELSE frm END AS peer,MAX(id) AS mid,SUM(CASE WHEN tou=? AND read=0 THEN 1 ELSE 0 END) AS unread FROM msgs WHERE frm=? OR tou=? GROUP BY 1",(me,me,me,me)).fetchall():
     agg[r["peer"]]=(r["mid"],r["unread"] or 0)
    last={}
    mids=[v[0] for v in agg.values() if v[0]]
    if mids:
     ph=",".join("?"*len(mids))
     for r in c.execute(f"SELECT id,text,attach_kind,ts FROM msgs WHERE id IN ({ph})",mids).fetchall():
      last[r["id"]]=r
    out={"people":[],"cloud":True}
    for r in rows:
     x=add_online({k:r[k] for k in ("id","name","photo","country","last_seen")})
     mid,unread=agg.get(r["id"],(None,0)); lm=last.get(mid)
     x["last"]=(lm["text"] or {"voice":"🎙️ Nota de voz","image":"🖼️ Foto","video":"🎬 Vídeo","file":"📎 Archivo"}.get(lm["attach_kind"],"")) if lm else ""
     x["ts"]=lm["ts"] if lm else 0; x["unread"]=unread; out["people"].append(x)
    out["people"].sort(key=lambda x:(-(x["ts"] or 0),x["name"] or ""))
   elif a=="messages":
    need(); uid=int_id(d.get("uid")); since=int(d.get("since") or 0)
    before=int_id(d["before"]) if d.get("before") else None
    if before:
     rows=list(reversed(c.execute("SELECT * FROM msgs WHERE id<? AND ((frm=? AND tou=?) OR (frm=? AND tou=?)) ORDER BY id DESC LIMIT 30",(before,me,uid,uid,me)).fetchall()))
    elif since>0:
     rows=c.execute("SELECT * FROM msgs WHERE id>? AND ((frm=? AND tou=?) OR (frm=? AND tou=?)) ORDER BY id LIMIT 50",(since,me,uid,uid,me)).fetchall()
    else:
     rows=list(reversed(c.execute("SELECT * FROM msgs WHERE (frm=? AND tou=?) OR (frm=? AND tou=?) ORDER BY id DESC LIMIT 30",(me,uid,uid,me)).fetchall()))
    c.execute("UPDATE msgs SET read=1 WHERE frm=? AND tou=? AND read=0",(uid,me))
    peer_read=c.execute("SELECT MAX(id) FROM msgs WHERE frm=? AND tou=? AND read=1",(me,uid)).fetchone()[0] or 0
    msgs=add_msg_reactions("dm",[attach_out(dict(r)) for r in rows])
    out={"messages":msgs,"cloud":True,"peerRead":peer_read,"peerTyping":peer_typing(uid,me)}
   elif a=="sendMsg":
    need(); uid=int_id(d.get("uid")); text=clean_text(d.get("text",""),2000)
    if text.startswith("sticker:") and text[8:] not in ("❤️","😂","👍","🔥","👏","😮","😢","😡","🎉","🌊","⭐","🫧"): raise ValueError("Sticker no válido")
    att=d.get("attachment")
    if not text and not att: raise ValueError("Escribe un mensaje o adjunta algo")
    if not c.execute("SELECT 1 FROM users WHERE id=?",(uid,)).fetchone(): raise ValueError("Usuario no encontrado")
    if blocked_between(uid): raise ValueError("No puedes enviar mensajes a esta persona (bloqueo activo)")
    if not can_access(c,me,uid,"privacy_write"): raise ValueError("Esta persona no acepta mensajes de quien no es su gente. Añádela como amiga primero")
    reply_to=int_id(d["replyTo"]) if d.get("replyTo") else 0; reply_text=""
    if reply_to:
     orig=c.execute("SELECT text,attach_kind FROM msgs WHERE id=? AND ((frm=? AND tou=?) OR (frm=? AND tou=?))",(reply_to,me,uid,uid,me)).fetchone()
     if not orig: raise ValueError("El mensaje citado no existe en esta conversación")
     reply_text=reply_fields(orig)
    stored_att=store_attachment(att,c) if att else EMPTY_ATTACH
    ts=int(time.time()*1000); cur=c.execute("INSERT INTO msgs(frm,tou,text,ts,attach_name,attach_mime,attach_data,attach_kind,attach_duration,reply_to,reply_text) VALUES(?,?,?,?,?,?,?,?,?,?,?)",(me,uid,text,ts,stored_att["attach_name"],stored_att["attach_mime"],stored_att["attach_data"],stored_att["attach_kind"],stored_att["attach_duration"],reply_to,reply_text)); notify(c,uid,me,"te ha enviado un mensaje privado","messages")
    pending_events.append(dm_key(me,uid)); out={"ok":True,"id":cur.lastrowid,"ts":ts,"cloud":True}
   elif a=="notifications":
    need()
    if d.get("light"):
     latest=c.execute("SELECT n.id,n.text,n.ts,u.name,(SELECT COUNT(*) FROM notifs WHERE uid=? AND read=0) AS unread,(SELECT COUNT(*) FROM msgs WHERE tou=? AND read=0) AS unread_msgs FROM notifs n JOIN users u ON u.id=n.frm WHERE n.uid=? ORDER BY n.id DESC LIMIT 1",(me,me,me)).fetchone()
     if latest:
      out={"unread":latest[4],"unreadMsgs":latest[5],
           "latest":{"id":latest[0],"text":latest[1],"ts":latest[2],"uname":latest[3]}}
     else:
      r=c.execute("SELECT (SELECT COUNT(*) FROM notifs WHERE uid=? AND read=0) AS unread,(SELECT COUNT(*) FROM msgs WHERE tou=? AND read=0) AS unread_msgs",(me,me)).fetchone()
      out={"unread":r[0],"unreadMsgs":r[1],"latest":None}
    else:
     rows=c.execute("SELECT n.*,u.name uname,u.photo uphoto FROM notifs n JOIN users u ON u.id=n.frm WHERE n.uid=? ORDER BY ts DESC LIMIT 30",(me,)).fetchall()
     out={"notifications":[dict(r) for r in rows],"unread":sum(1 for r in rows if not r["read"])}
   elif a=="markNotifs": need(); c.execute("UPDATE notifs SET read=1 WHERE uid=?",(me,)); out={"ok":True}
   elif a=="chatRooms":
    need(); out={"rooms":[{"id":k,"name":v} for k,v in ROOMS.items()],"countries":[{"code":k,"name":v} for k,v in COUNTRIES.items()]}
   elif a in ("chatHistory","chatSend","chatDelete","chatReport","chatBlock","chatUnblock","chatBlocked"):
    need()
    if a=="chatBlocked":
     out={"blocked":[dict(r) for r in c.execute("SELECT u.id,u.name,u.photo,u.country FROM blocks b JOIN users u ON u.id=b.b WHERE b.a=? ORDER BY u.name",(me,)).fetchall()]}
    elif a=="chatBlock":
     uid=int(d["uid"])
     if uid==me: raise ValueError("No puedes bloquearte a ti mismo")
     if not c.execute("SELECT 1 FROM users WHERE id=?",(uid,)).fetchone(): raise ValueError("Usuario no encontrado")
     c.execute("INSERT OR IGNORE INTO blocks VALUES(?,?)",(me,uid)); out={"ok":True}
    elif a=="chatUnblock":
     c.execute("DELETE FROM blocks WHERE a=? AND b=?",(me,int(d["uid"]))); out={"ok":True}
    elif a=="chatDelete":
     mid=int_id(d.get("id"))
     r=c.execute("SELECT attach_data FROM chat_msgs WHERE id=? AND uid=?",(mid,me)).fetchone()
     cur=c.execute("DELETE FROM chat_msgs WHERE id=? AND uid=?",(mid,me))
     if not cur.rowcount: raise ValueError("Solo puedes borrar tus mensajes")
     if r: pending_deletes.append(r[0])
     c.execute("DELETE FROM msg_reactions WHERE kind='chat' AND target=?",(mid,))
     out={"ok":True}
    elif a=="chatReport":
     mid=int(d["id"])
     if not c.execute("SELECT 1 FROM chat_msgs WHERE id=?",(mid,)).fetchone(): raise ValueError("Mensaje no encontrado")
     c.execute("INSERT OR IGNORE INTO chat_reports(msg,reporter,reason,ts) VALUES(?,?,?,?)",(mid,me,str(d.get("reason",""))[:200],int(time.time()*1000)))
     out={"ok":True,"reported":True}
    else:
     room=clean_room(d.get("room"))
     now=int(time.time()*1000)
     if me not in PRESENCE or now-PRESENCE[me].get("infoTs",0)>300000:
      u=c.execute("SELECT name,photo,country FROM users WHERE id=?",(me,)).fetchone()
      presence_touch(me,room,{"name":u[0] if u else "?","photo":u[1] if u else "","country":u[2] if u else "ES","infoTs":now})
     else: presence_touch(me,room)
     if a=="chatSend":
      text=clean_text(d.get("text",""),500)
      att=d.get("attachment")
      if not text and not att: raise ValueError("Escribe un mensaje o adjunta algo")
      recent=c.execute("SELECT COUNT(*) FROM chat_msgs WHERE uid=? AND ts>?",(me,now-10000)).fetchone()[0]
      if recent>=5: raise ValueError("Vas muy rápido. Espera unos segundos (anti-spam)")
      reply_to=int_id(d["replyTo"]) if d.get("replyTo") else 0; reply_text=""
      if reply_to:
       orig=c.execute("SELECT text,attach_kind FROM chat_msgs WHERE id=? AND room=?",(reply_to,room)).fetchone()
       if not orig: raise ValueError("El mensaje citado no existe en esta sala")
       reply_text=reply_fields(orig)
      stored_att=store_attachment(att,c) if att else EMPTY_ATTACH
      cur=c.execute("INSERT INTO chat_msgs(room,uid,text,ts,attach_name,attach_mime,attach_data,attach_kind,attach_duration,reply_to,reply_text) VALUES(?,?,?,?,?,?,?,?,?,?,?)",(room,me,text,now,stored_att["attach_name"],stored_att["attach_mime"],stored_att["attach_data"],stored_att["attach_kind"],stored_att["attach_duration"],reply_to,reply_text))
      pending_events.append(f"chat:{room}"); out={"ok":True,"id":cur.lastrowid,"ts":now,"cloud":True}
     else:
      since=int(d.get("since") or 0)
      before=int_id(d["before"]) if d.get("before") else None
      if before:
       rows=c.execute("SELECT m.*,u.name uname,u.photo uphoto,u.country ucountry FROM chat_msgs m JOIN users u ON u.id=m.uid WHERE m.room=? AND m.id<? AND m.uid NOT IN(SELECT b FROM blocks WHERE a=?) ORDER BY m.id DESC LIMIT 30",(room,before,me)).fetchall()
      else:
       rows=c.execute("SELECT m.*,u.name uname,u.photo uphoto,u.country ucountry FROM chat_msgs m JOIN users u ON u.id=m.uid WHERE m.room=? AND m.id>? AND m.uid NOT IN(SELECT b FROM blocks WHERE a=?) ORDER BY m.id DESC LIMIT 50",(room,since,me)).fetchall()
      msgs=add_msg_reactions("chat",[attach_out(dict(r)) for r in reversed(rows)])
      for m in msgs: m["countryName"]=COUNTRIES.get(m.get("ucountry") or "OT","Otro país")
      blocked_ids=set(r[0] for r in c.execute("SELECT b FROM blocks WHERE a=?",(me,)).fetchall())
      all_online=[u for u in presence_online(now) if u["id"] not in blocked_ids]
      online=[u for u in all_online if u.get("room")==room]
      for u in online:
       u["countryName"]=COUNTRIES.get(u.get("country") or "OT","Otro país"); u.pop("infoTs",None); u.pop("ts",None)
       if u["id"] in known and str(u.get("photo","")).startswith("data:"): u["photo"]=""
      counts={}
      for u in all_online: counts[u.get("room")]=counts.get(u.get("room"),0)+1
      out={"room":room,"roomName":ROOMS[room],"cloud":True,"messages":msgs,"online":online,"onlineCount":len(online),"roomCounts":counts,"typingUsers":room_typing(room,me,blocked_ids)}
      if since==0:  # bloqueados solo en la carga inicial, no en cada sondeo
       out["blocked"]=[dict(r) for r in c.execute("SELECT u.id,u.name,u.photo,u.country FROM blocks b JOIN users u ON u.id=b.b WHERE b.a=?",(me,)).fetchall()]
   elif a in ("gameCreate","gameQuick","gameJoin","gameList","gameState","gameStart","gameMove","gameShoot","gameEmote","gameLeave"):
    need()
    with GAME_LOCK:
     now=time.time(); game_cleanup(now)
     if a=="gameList":
      out={"rooms":[{"code":r["code"],"status":r["status"],"players":len(r["players"]),"hostName":(r["players"].get(r["host"]) or {}).get("name","?")} for r in GAME_ROOMS.values() if not r["private"] and r["status"]!="finished"]}
     elif a=="gameCreate":
      r=game_new_room(me,private=d.get("private",True),duration=d.get("duration",90)); game_add_player(c,r,me); out={"game":game_state(r,me)}
     elif a=="gameQuick":
      cand=[r for r in GAME_ROOMS.values() if not r["private"] and r["status"]=="lobby" and len(r["players"])<8]
      r=cand[0] if cand else game_new_room(me,private=False,duration=90)
      game_add_player(c,r,me); out={"game":game_state(r,me)}
     elif a=="gameJoin":
      r=game_room(d.get("code")); game_add_player(c,r,me); out={"game":game_state(r,me)}
     else:
      r=game_room(d.get("code"))
      if me not in r["players"]: raise ValueError("No estás en esa sala")
      pl=r["players"][me]; pl["seen"]=now
      if a=="gameLeave":
       del r["players"][me]
       if not r["players"]: GAME_ROOMS.pop(r["code"],None)
       elif r["host"]==me: r["host"]=next(iter(r["players"]))
       out={"ok":True}
      elif a=="gameStart":
       if r["host"]!=me: raise ValueError("Solo quien creó la sala puede empezar")
       if r["status"]=="playing": raise ValueError("La partida ya está en marcha")
       for q in r["players"].values(): q["score"]=0; q["stunUntil"]=0
       r["stars"]=[game_spawn(r) for _ in range(12)]+[game_spawn(r,True)]
       r["mines"]=[{"id":secrets.token_hex(4),"x":random.randint(70,GAME_W-70),"y":random.randint(70,GAME_H-70)} for _ in range(5)]
       r["emotes"]=[]; r["winner"]=None; r["status"]="playing"; r["startsAt"]=now; r["endsAt"]=now+r["duration"]
       out={"game":game_state(r,me,d.get("knownPhotos"))}
      elif a=="gameMove":
       if r["status"]=="playing" and now<r["endsAt"] and now>=pl["stunUntil"]:
        try: tx,ty=float(d.get("x",pl["x"])),float(d.get("y",pl["y"]))
        except Exception: raise ValueError("Posición no válida")
        tx=max(30,min(GAME_W-30,tx)); ty=max(30,min(GAME_H-30,ty))
        dt=max(0.05,min(1.0,now-pl["lastMove"])); maxd=280*dt+8
        dx,dy=tx-pl["x"],ty-pl["y"]; dist=math.hypot(dx,dy)
        if dist>maxd and dist>0: tx=pl["x"]+dx/dist*maxd; ty=pl["y"]+dy/dist*maxd
        if dist>2: pl["dir"]=math.atan2(dy,dx)
        pl["x"],pl["y"]=round(tx,1),round(ty,1)
        # recoger estrellas (puntos solo en servidor)
        for st in list(r["stars"]):
         if math.hypot(pl["x"]-st["x"],pl["y"]-st["y"])<48:
          pl["score"]+=st["pts"]; r["stars"].remove(st); r["stars"].append(game_spawn(r,st["golden"]))
        # minas: aturden 1,5 s y reaparecen en otro sitio
        for mn in r["mines"]:
         if math.hypot(pl["x"]-mn["x"],pl["y"]-mn["y"])<38:
          pl["stunUntil"]=now+1.5; mn["x"]=random.randint(70,GAME_W-70); mn["y"]=random.randint(70,GAME_H-70); break
       pl["lastMove"]=now; out={"game":game_state(r,me,d.get("knownPhotos"))}
      elif a=="gameShoot":
       hit=None
       if r["status"]=="playing" and now<r["endsAt"] and now>=pl["stunUntil"] and now-pl["lastShot"]>=1.0:
        pl["lastShot"]=now
        try: ang=float(d.get("angle",pl["dir"]))
        except Exception: ang=pl["dir"]
        pl["dir"]=ang; best=None
        for q in r["players"].values():
         if q["uid"]==me: continue
         dx,dy=q["x"]-pl["x"],q["y"]-pl["y"]; dist=math.hypot(dx,dy)
         if dist<190 and dist>0:
          diff=abs((math.atan2(dy,dx)-ang+math.pi)%(2*math.pi)-math.pi)
          if diff<0.45 and (best is None or dist<best[0]): best=(dist,q)
        if best: best[1]["stunUntil"]=now+1.5; hit=best[1]["uid"]; pl["score"]+=5
       out={"ok":True,"hit":hit,"game":game_state(r,me,d.get("knownPhotos"))}
      elif a=="gameEmote":
       text=str(d.get("text","")).strip()
       if text not in ("👋 ¡Hola!","😂 ¡Ja, ja!","⭐ ¡Esa estrella es mía!","💪 ¡Vamos!","🎉 ¡Bien jugado!","😱 ¡Cuidado!"): raise ValueError("Emote no válido")
       if r["emotes"] and r["emotes"][-1]["uid"]==me and now-r["emotes"][-1]["ts"]<2: raise ValueError("Espera un poco")
       r["emotes"].append({"uid":me,"name":pl["name"],"text":text,"ts":now}); r["emotes"]=r["emotes"][-30:]
       out={"game":game_state(r,me,d.get("knownPhotos"))}
      else: # gameState
       out={"game":game_state(r,me,d.get("knownPhotos"))}
   elif a in ("zombieCreate","zombieQuick","zombieSolo","zombieJoin","zombieList","zombieState","zombieStart","zombieMove","zombieShoot","zombieRevive","zombieEmote","zombieLeave"):
    need()
    with ZOMBIE_LOCK:
     if a=="zombieList":
      zombie_cleanup(time.time())
      out={"rooms":[{"code":r["code"],"status":r["status"],"players":len(r["players"]),"wave":r["wave"],"hostName":(r["players"].get(r["host"]) or {}).get("name","?")} for r in ZOMBIE_ROOMS.values() if not r["private"] and r["status"]!="finished"]}
     elif a in ("zombieCreate","zombieQuick","zombieSolo"):
      if a=="zombieQuick":
       cand=[r for r in ZOMBIE_ROOMS.values() if not r["private"] and r["status"]=="lobby" and len(r["players"])<6]
       r=cand[0] if cand else zombie_new_room(me,private=False)
      else: r=zombie_new_room(me,private=True if a=="zombieSolo" else bool(d.get("private",True)))
      zombie_add(c,r,me)
      if a=="zombieSolo":
       r["status"]="playing"; r["solo"]=True; zombie_spawn_wave(r)
      rec=c.execute("SELECT best_wave,best_score FROM zombie_records WHERE uid=?",(me,)).fetchone()
      out={"ok":True,"zombie":zombie_state(r,me),"code":r["code"],"solo":a=="zombieSolo","record":{"bestWave":rec[0] if rec else 0,"bestScore":rec[1] if rec else 0}}
     else:
      r=zombie_room(d.get("code"))
      if a=="zombieJoin": zombie_add(c,r,me); out={"ok":True,"zombie":zombie_state(r,me),"code":r["code"]}
      elif a=="zombieLeave":
       r["players"].pop(me,None)
       if r["players"] and r["host"]==me: r["host"]=next(iter(r["players"]))
       if not r["players"]: ZOMBIE_ROOMS.pop(r["code"],None)
       out={"ok":True}
      else:
       if me not in r["players"]: raise ValueError("Únete a la sala primero")
       pl=r["players"][me]; pl["seen"]=time.time(); zombie_tick(r)
       if a=="zombieStart":
        if r["host"]!=me: raise ValueError("Solo el anfitrión puede empezar")
        if r["status"]=="playing": raise ValueError("Ya estáis jugando")
        r["status"]="playing"; r["wave"]=0; r["teamScore"]=0; r["won"]=False
        for q in r["players"].values(): q["hp"]=100; q["down"]=False; q["score"]=0; q["kills"]=0
        zombie_spawn_wave(r)
       elif a=="zombieMove":
        if r["status"]=="playing" and not pl["down"]:
         try: tx,ty=float(d.get("x")),float(d.get("y"))
         except Exception: raise ValueError("Posición no válida")
         # velocidad máxima validada en servidor: 260 px/s
         now=time.time(); dt=max(.05,min(1,now-pl.get("lastMove",now))); pl["lastMove"]=now
         dx,dy=tx-pl["x"],ty-pl["y"]; dist=(dx*dx+dy*dy)**.5; maxd=260*dt+20
         if dist>maxd: tx,ty=pl["x"]+dx/dist*maxd,pl["y"]+dy/dist*maxd
         pl["x"],pl["y"]=max(30,min(GAME_W-30,tx)),max(30,min(GAME_H-30,ty))
         if dist>1: pl["dir"]=math.atan2(dy,dx)
       elif a=="zombieShoot":
        if r["status"]!="playing": raise ValueError("La partida no ha empezado")
        if pl["down"]: raise ValueError("Estás caído, espera a que te revivan")
        now=time.time()
        if now-pl["lastShot"]<0.25: raise ValueError("Vas muy rápido")
        pl["lastShot"]=now
        zid=str(d.get("zombie","")); z=next((x for x in r["zombies"] if x["id"]==zid),None)
        if not z: raise ValueError("Ese zombi ya no está")
        dist=((z["x"]-pl["x"])**2+(z["y"]-pl["y"])**2)**.5
        if dist>900: raise ValueError("Zombi demasiado lejos")
        z["hp"]-=34; pl["dir"]=math.atan2(z["y"]-pl["y"],z["x"]-pl["x"])
        if z["hp"]<=0:
         r["zombies"].remove(z); pl["kills"]+=1; pts=50 if z["kind"]=="bruto" else 20
         pl["score"]+=pts; r["teamScore"]+=pts; zombie_tick(r)
       elif a=="zombieRevive":
        if pl["down"]: raise ValueError("Estás caído")
        uid=int_id(d.get("uid")); mate=r["players"].get(uid)
        if not mate or not mate["down"]: raise ValueError("Ese compañero no está caído")
        if ((mate["x"]-pl["x"])**2+(mate["y"]-pl["y"])**2)**.5>90: raise ValueError("Acércate a tu compañero para revivirlo")
        mate["down"]=False; mate["hp"]=50; pl["score"]+=30; r["teamScore"]+=30
       elif a=="zombieEmote":
        text=str(d.get("text","")).strip()
        if text not in ZOMBIE_EMOTES: raise ValueError("Emote no válido")
        r["emotes"].append({"uid":me,"name":pl["name"],"text":text,"ts":int(time.time()*1000)})
       st=zombie_state(r,me)
       c.execute("INSERT INTO zombie_records(uid,best_wave,best_score,ts) VALUES(?,?,?,?) ON CONFLICT(uid) DO UPDATE SET best_wave=MAX(best_wave,excluded.best_wave),best_score=MAX(best_score,excluded.best_score),ts=excluded.ts",(me,r["wave"],pl["score"],int(time.time()*1000))) if not USE_PG else c.execute("INSERT INTO zombie_records(uid,best_wave,best_score,ts) VALUES(?,?,?,?) ON CONFLICT(uid) DO UPDATE SET best_wave=GREATEST(zombie_records.best_wave,EXCLUDED.best_wave),best_score=GREATEST(zombie_records.best_score,EXCLUDED.best_score),ts=EXCLUDED.ts",(me,r["wave"],pl["score"],int(time.time()*1000)))
       rec=c.execute("SELECT best_wave,best_score FROM zombie_records WHERE uid=?",(me,)).fetchone()
       out={"ok":True,"zombie":st,"code":r["code"],"record":{"bestWave":rec[0] if rec else 0,"bestScore":rec[1] if rec else 0}}
   elif a in ("cartasCreate","cartasQuick","cartasSolo","cartasJoin","cartasList","cartasState","cartasStart","cartasPlay","cartasDraw","cartasPass","cartasUno","cartasBotAdd","cartasBotRemove","cartasLeave","cartasChat"):
    need()
    with CARTAS_LOCK:
     cartas_cleanup(time.time())
     if a=="cartasList":
      out={"rooms":[{"code":r["code"],"status":r["status"],"players":len(r["players"]),
        "hostName":(r["players"].get(r["host"]) or {}).get("name","?")}
        for r in CARTAS_ROOMS.values() if not r["private"] and r["status"]=="lobby"]}
     elif a in ("cartasCreate","cartasQuick","cartasSolo","cartasJoin"):
      for r0 in list(CARTAS_ROOMS.values()):
       if me in r0["players"] and not (a=="cartasJoin" and r0["code"]==str(d.get("code") or "").strip().upper()):
        cartas_leave(r0,me)
      if a=="cartasCreate":
       r=cartas_new_room(me,private=d.get("private",True)); cartas_seat(c,r,me)
      elif a=="cartasSolo":
       r=cartas_new_room(me,private=True); cartas_seat(c,r,me); cartas_add_bot(r); cartas_start(r)
      elif a=="cartasQuick":
       cand=[r for r in CARTAS_ROOMS.values() if not r["private"] and r["status"]=="lobby" and len(r["players"])<4]
       r=cand[0] if cand else cartas_new_room(me,private=False); cartas_seat(c,r,me)
      else:
       r=cartas_room(d.get("code")); cartas_seat(c,r,me)
      out={"cartas":cartas_state(r,me)}
     else:
      r=cartas_room(d.get("code"))
      if me not in r["players"]: raise ValueError("No estás en esa sala")
      r["players"][me]["seen"]=time.time()
      if a=="cartasLeave":
       cartas_leave(r,me); out={"ok":True}
      elif a=="cartasStart":
       if r["host"]!=me: raise ValueError("Solo quien creó la sala puede empezar")
       if r["status"]=="playing": raise ValueError("La partida ya ha empezado")
       cartas_start(r); out={"cartas":cartas_state(r,me)}
      elif a=="cartasPlay":
       cartas_play(r,me,d.get("index"),d.get("color")); out={"cartas":cartas_state(r,me)}
      elif a=="cartasDraw":
       cartas_draw(r,me); out={"cartas":cartas_state(r,me)}
      elif a=="cartasPass":
       cartas_pass(r,me); out={"cartas":cartas_state(r,me)}
      elif a=="cartasUno":
       p=r["players"][me]
       if len(p["hand"])>2: raise ValueError("Di ¡Uno! cuando te queden 2 cartas o menos")
       p["saidUno"]=True; cartas_log(r,f"📣 {p['name']} dice ¡UNO!")
       out={"cartas":cartas_state(r,me)}
      elif a in ("cartasBotAdd","cartasBotRemove"):
       if r["host"]!=me: raise ValueError("Solo quien creó la sala puede añadir bots")
       if a=="cartasBotAdd": cartas_add_bot(r)
       else:
        if r["status"]=="playing": raise ValueError("Quita bots antes de empezar")
        bots=[u for u in r["order"] if r["players"][u].get("bot")]
        if not bots: raise ValueError("No hay bots en la sala")
        cartas_leave(r,bots[-1])
       out={"cartas":cartas_state(r,me)}
      elif a=="cartasChat":
       text=clean_text(d.get("text",""),300,required=True,label="un mensaje")
       r["chatSeq"]+=1
       msg={"seq":r["chatSeq"],"uid":me,"name":r["players"][me]["name"],
            "photo":r["players"][me].get("photo",""),"text":text,"ts":int(time.time()*1000)}
       r["chat"].append(msg); r["chat"]=r["chat"][-60:]
       out={"ok":True,"msg":msg,"cartas":cartas_state(r,me)}
      else:
       out={"cartas":cartas_state(r,me)}
   elif a in ("pokerBalance","pokerRefill","pokerCreate","pokerQuick","pokerJoin","pokerList","pokerState","pokerStart","pokerAct","pokerEmote","pokerLeave","pokerChat","pokerBotAdd","pokerBotRemove","pokerVoiceJoin","pokerVoiceLeave","pokerVoiceSignal","pokerVoicePoll"):
    need()
    with POKER_LOCK:
     now=time.time(); poker_cleanup(now)
     if a=="pokerBalance":
      row=poker_balance(c,me)
      out={"balance":row["chips"],"escrow":row["escrow"],"inTable":poker_in_table(me),
           "refillIn":max(0,int(row["last_refill"]+POKER_REFILL_COOLDOWN-now))}
     elif a=="pokerRefill":
      if poker_in_table(me): raise ValueError("Levántate de la mesa para recargar fichas")
      row=poker_balance(c,me)
      if row["chips"]>=500: raise ValueError("Solo puedes recargar gratis si te quedan menos de 500 fichas")
      if now-row["last_refill"]<POKER_REFILL_COOLDOWN:
       raise ValueError(f"Recarga gratis disponible en {int((row['last_refill']+POKER_REFILL_COOLDOWN-now)//60)+1} minutos")
      c.execute("UPDATE poker_chips SET chips=?,last_refill=? WHERE uid=?",(row["chips"]+POKER_REFILL,int(now),me))
      out={"ok":True,"balance":row["chips"]+POKER_REFILL,"added":POKER_REFILL}
     elif a=="pokerList":
      out={"tables":[{"code":t["code"],"status":t["status"],"players":len([p for p in t["players"].values() if not p.get("left")]),
        "hostName":(t["players"].get(t["host"]) or {}).get("name","?")} for t in POKER_TABLES.values() if not t["private"]],
       "balance":poker_balance(c,me)["chips"]}
     elif a in ("pokerCreate","pokerQuick","pokerJoin"):
      # Si ya está en otra mesa, salir primero (recupera su pila).
      for t0 in list(POKER_TABLES.values()):
       if me in t0["players"] and not (a=="pokerJoin" and t0["code"]==str(d.get("code") or "").strip().upper()):
        poker_leave(c,t0,me)
      if a=="pokerCreate":
       t=poker_new_table(me,private=d.get("private",True))
      elif a=="pokerQuick":
       cand=[t for t in POKER_TABLES.values() if not t["private"] and t["status"] in ("lobby","showdown")
             and len([p for p in t["players"].values() if not p.get("left")])<6]
       t=cand[0] if cand else poker_new_table(me,private=False)
      else:
       t=poker_table(d.get("code"))
      poker_seat(c,t,me,d.get("buyin",1000))
      out={"poker":poker_state(c,t,me,d.get("knownPhotos"))}
     else:
      t=poker_table(d.get("code"))
      if me not in t["players"]: raise ValueError("No estás sentado en esa mesa")
      t["players"][me]["seen"]=now
      if a=="pokerLeave":
       poker_leave(c,t,me); out={"ok":True,"balance":poker_balance(c,me)["chips"]}
      elif a=="pokerStart":
       if t["host"]!=me: raise ValueError("Solo quien creó la mesa puede repartir")
       if t["status"]=="playing": raise ValueError("Ya hay una mano en curso")
       poker_start_hand(c,t); out={"poker":poker_state(c,t,me,d.get("knownPhotos"))}
      elif a=="pokerAct":
       poker_tick(c,t)
       poker_act(c,t,me,str(d.get("move","")),d.get("amount"))
       out={"poker":poker_state(c,t,me,d.get("knownPhotos"))}
      elif a in ("pokerBotAdd","pokerBotRemove"):
       if t["host"]!=me: raise ValueError("Solo quien creó la mesa puede añadir bots")
       if a=="pokerBotAdd":
        if t["status"]=="playing": raise ValueError("Añade bots entre manos, no con una mano en curso")
        if len([x for x in t["players"].values() if not x.get("left")])>=6: raise ValueError("La mesa está llena (máximo 6)")
        t["botSeq"]=t.get("botSeq",0)+1; buid=-t["botSeq"]
        seat=next(i for i in range(6) if i not in [x["seat"] for x in t["players"].values()])
        names=["Bot Monstruito","Bot Estrella","Bot Burbuja","Bot Zombi","Bot Arena"]
        t["players"][buid]={"uid":buid,"name":"🤖 "+names[(t["botSeq"]-1)%len(names)],"photo":"","country":"OT",
         "seat":seat,"stack":1000,"hole":[],"bet":0,"betHand":0,"folded":False,"allin":False,
         "seen":now,"lastAction":"Bot de práctica"}
        poker_log(t,f"{t['players'][buid]['name']} se sienta (bot de práctica, fichas virtuales)")
       else:
        bots=[x for x in t["players"].values() if x["uid"]<0]
        if not bots: raise ValueError("No hay bots en la mesa")
        if t["status"]=="playing": raise ValueError("Quita bots entre manos")
        b=bots[-1]; del t["players"][b["uid"]]; poker_log(t,f"{b['name']} se levanta")
       out={"poker":poker_state(c,t,me,d.get("knownPhotos"))}
      elif a=="pokerChat":
       text=clean_text(d.get("text",""),300,required=True,label="un mensaje")
       times=[x for x in t["chatTimes"].get(me,[]) if now-x<10]
       if times and now-times[-1]<0.8: raise ValueError("Vas muy rápido. Espera un segundo (anti-spam)")
       if len(times)>=6: raise ValueError("Vas muy rápido. Espera unos segundos (anti-spam)")
       times.append(now); t["chatTimes"][me]=times; t["chatSeq"]+=1
       msg={"seq":t["chatSeq"],"uid":me,"name":t["players"][me]["name"],
            "photo":t["players"][me].get("photo",""),"text":text,"ts":int(now*1000)}
       t["chat"].append(msg); t["chat"]=t["chat"][-100:]
       out={"ok":True,"msg":msg,"poker":poker_state(c,t,me,d.get("knownPhotos"))}
      elif a=="pokerVoiceJoin":
       t["voicePeers"].add(me)
       out={"ok":True,"voicePeers":sorted(t["voicePeers"]),"poker":poker_state(c,t,me,d.get("knownPhotos"))}
      elif a=="pokerVoiceLeave":
       t["voicePeers"].discard(me); t["voiceSignals"].pop(me,None)
       out={"ok":True,"voicePeers":sorted(t["voicePeers"])}
      elif a=="pokerVoiceSignal":
       if me not in t["voicePeers"]: raise ValueError("Activa la voz de la mesa primero")
       to=int_id(d.get("to"),"Destinatario no válido")
       if to==me or to not in t["voicePeers"] or to not in t["players"]:
        raise ValueError("Esa persona no está en la voz de la mesa")
       data=clean_payload(d.get("data"),20000,"la señal de voz")
       q=t["voiceSignals"].setdefault(to,[]); q.append({"from":me,"data":data})
       t["voiceSignals"][to]=q[-60:]
       out={"ok":True}
      elif a=="pokerVoicePoll":
       out={"ok":True,"signals":t["voiceSignals"].pop(me,[]),
            "voicePeers":sorted(t["voicePeers"])}
      elif a=="pokerEmote":
       text=str(d.get("text","")).strip()
       if text not in POKER_EMOTES: raise ValueError("Emote no válido")
       if t["emotes"] and t["emotes"][-1]["uid"]==me and now-t["emotes"][-1]["ts"]<2: raise ValueError("Espera un poco")
       t["emotes"].append({"uid":me,"name":t["players"][me]["name"],"text":text,"ts":now}); t["emotes"]=t["emotes"][-30:]
       out={"poker":poker_state(c,t,me,d.get("knownPhotos"))}
      else: # pokerState
       out={"poker":poker_state(c,t,me,d.get("knownPhotos"))}
   elif a in ("react","share","createStory","stories","deleteStory","groups","createGroup","joinGroup","leaveGroup","groupPosts","createGroupPost","saveToggle","saved","searchAll","callStart","callPoll","callAnswer","callIce","callEnd","callState","liveCreate","liveList","liveJoin","liveLeave","liveEnd","liveComment","liveReact","liveState","liveSignal","livePoll","liveRequestSpeak","liveSpeakDecision","liveKick"):
    need()
    if a=="react":
     kind=clean_kind(d.get("kind")); tid=int_id(d.get("target")); reaction=str(d.get("reaction","")).strip().lower()
     if reaction not in REACTION_TYPES: raise ValueError("Reacción no válida")
     active=do_react(kind,tid,reaction)
     likes,ncomments,liked,reactions,my_reaction,nshares,saved=counts(kind,tid)
     out={"ok":True,"reaction":active,"myReaction":my_reaction,"reactions":reactions,"likes":likes,"liked":liked}
    elif a=="share":
     kind=clean_kind(d.get("kind")); tid=int_id(d.get("target")); text=clean_text(d.get("text",""),2000)
     owner=target_owner(kind,tid)
     if canon_kind(kind)=="post":
      orig=c.execute("SELECT text,photo,video,thumb FROM posts WHERE id=?",(tid,)).fetchone()
      snap_text,photo,video,thumb=orig[0] or "",orig[1] or "",orig[2] or "",orig[3] or ""
     else:
      orig=c.execute("SELECT caption,photo FROM photos WHERE id=?",(tid,)).fetchone()
      snap_text,photo,video,thumb=orig[0] or "",orig[1] or "","",""
     final_text=(text+"\n\n"+snap_text).strip() if text and snap_text else (text or snap_text)
     cur=c.execute("INSERT INTO posts(uid,wall,text,photo,video,thumb,shared_kind,shared_target,ts) VALUES(?,?,?,?,?,?,?,?,?)",(me,me,final_text,photo,video,thumb,kind,tid,int(time.time()*1000)))
     notify(c,owner,me,"ha compartido tu "+{"post":"publicación","photo":"foto","video":"vídeo"}[kind])
     out={"ok":True,"id":cur.lastrowid}
    elif a=="createStory":
     photo=d.get("photo","") or ""; video=d.get("video","") or ""; thumb=d.get("thumb","") or ""
     text=clean_text(d.get("text",""),500)
     if not isinstance(photo,str) or not isinstance(video,str) or not isinstance(thumb,str): raise ValueError("Foto o vídeo no válido")
     if not photo and not video: raise ValueError("Añade una foto o un vídeo a la historia")
     ts=int(time.time()*1000); expires=ts+86400000
     # v26 idempotente: reintentar la misma historia en 2 min no duplica.
     dup=c.execute("SELECT id,expires FROM stories WHERE uid=? AND text=? AND ts>? AND ((photo<>'' AND ?<>'') OR (video<>'' AND ?<>'')) ORDER BY ts DESC LIMIT 1",(me,text,ts-120000,photo,video)).fetchone()
     if dup:
      out={"ok":True,"id":dup[0],"expires":dup[1],"duplicate":True}
     else:
      cur=c.execute("INSERT INTO stories(uid,photo,video,thumb,text,ts,expires) VALUES(?,?,?,?,?,?,?)",(me,store_photo(photo,c) if photo else "",store_video(video,c) if video else "",store_photo(thumb,c) if thumb else "",text,ts,expires))
      out={"ok":True,"id":cur.lastrowid,"expires":expires}
    elif a=="stories":
     now=int(time.time()*1000)
     # v19: limpieza de caducadas como mucho cada 10 min, no en cada carga.
     if now-globals().get("_STORY_CLEAN_AT",0)>600000:
      globals()["_STORY_CLEAN_AT"]=now
      for r in c.execute("SELECT photo,video,thumb FROM stories WHERE expires<=?",(now,)).fetchall():
       pending_deletes.extend([r[0],r[1],r[2]])
      c.execute("DELETE FROM stories WHERE expires<=?",(now,))
     rows=c.execute("SELECT s.*,u.name uname,u.photo uphoto FROM stories s JOIN users u ON u.id=s.uid WHERE s.expires>? AND s.ts>? AND (s.uid=? OR NOT (LOWER(u.name) LIKE 'prueba %' OR LOWER(u.name)='prueba' OR LOWER(u.name) LIKE 'test %')) ORDER BY s.ts DESC LIMIT 120",(now,now-86400000,me)).fetchall()
     # v26: una historia por usuario (la última), con contador.
     grouped={}; order=[]
     for r in rows:
      x=dict(r)
      if x["uid"] in grouped: grouped[x["uid"]]["count"]+=1; continue
      x["count"]=1; grouped[x["uid"]]=x; order.append(x)
     out={"stories":order[:60]}
    elif a=="deleteStory":
     sid=int_id(d.get("id"))
     r=c.execute("SELECT photo,video,thumb FROM stories WHERE id=? AND uid=?",(sid,me)).fetchone()
     cur=c.execute("DELETE FROM stories WHERE id=? AND uid=?",(sid,me))
     if not cur.rowcount: raise ValueError("Solo puedes borrar tus historias")
     pending_deletes.extend([r[0],r[1],r[2]]); out={"ok":True}
    elif a=="groups":
     q=clean_text(d.get("q",""),80).replace("%","").replace("_","")
     like="%"+q+"%"
     rows=c.execute("SELECT g.*,u.name uname,u.photo uphoto,(SELECT COUNT(*) FROM group_members m WHERE m.group_id=g.id) members,EXISTS(SELECT 1 FROM group_members m2 WHERE m2.group_id=g.id AND m2.uid=?) joined FROM onda_groups g JOIN users u ON u.id=g.creator WHERE g.name LIKE ? OR g.topic LIKE ? OR g.description LIKE ? ORDER BY g.ts DESC LIMIT 15",(me,like,like,like)).fetchall()
     out={"groups":[group_dict(r) for r in rows]}
    elif a=="createGroup":
     name=clean_text(d.get("name",""),80,required=True,label="un nombre para el grupo")
     topic=clean_text(d.get("topic",""),80); description=clean_text(d.get("description",""),500)
     photo=d.get("photo","") or ""
     if not isinstance(photo,str): raise ValueError("Foto no válida")
     ts=int(time.time()*1000)
     cur=c.execute("INSERT INTO onda_groups(creator,name,topic,description,photo,ts) VALUES(?,?,?,?,?,?)",(me,name,topic,description,store_photo(photo,c) if photo else "",ts))
     gid=cur.lastrowid
     c.execute("INSERT INTO group_members(group_id,uid,ts) VALUES(?,?,?)",(gid,me,ts))
     out={"ok":True,"id":gid,"group":group_row(gid)}
    elif a in ("joinGroup","leaveGroup"):
     gid=int_id(d.get("group")); group_row(gid)
     if a=="joinGroup":
      c.execute("INSERT OR IGNORE INTO group_members(group_id,uid,ts) VALUES(?,?,?)",(gid,me,int(time.time()*1000)))
     else:
      c.execute("DELETE FROM group_members WHERE group_id=? AND uid=?",(gid,me))
     out={"ok":True,"group":group_row(gid)}
    elif a=="groupPosts":
     gid=int_id(d.get("group")); group_row(gid)
     if not c.execute("SELECT 1 FROM group_members WHERE group_id=? AND uid=?",(gid,me)).fetchone(): raise ValueError("Únete al grupo para ver sus publicaciones")
     rows=c.execute("SELECT p.*,u.name uname,u.photo uphoto FROM posts p JOIN users u ON u.id=p.uid WHERE p.group_id=? ORDER BY p.ts DESC LIMIT 15",(gid,)).fetchall()
     out={"posts":enrich_many("post",rows),"group":group_row(gid)}
    elif a=="createGroupPost":
     gid=int_id(d.get("group")); group_row(gid)
     if not c.execute("SELECT 1 FROM group_members WHERE group_id=? AND uid=?",(gid,me)).fetchone(): raise ValueError("Solo los miembros pueden publicar en el grupo")
     photo=d.get("photo","") or ""; video=d.get("video","") or ""; thumb=d.get("thumb","") or ""
     text=clean_text(d.get("text",""),2000)
     if not isinstance(photo,str) or not isinstance(video,str) or not isinstance(thumb,str): raise ValueError("Foto o vídeo no válido")
     if not text and not photo and not video: raise ValueError("Escribe algo o añade una foto o un vídeo")
     cur=c.execute("INSERT INTO posts(uid,wall,text,photo,video,thumb,group_id,ts) VALUES(?,?,?,?,?,?,?,?)",(me,0,text,store_photo(photo,c) if photo else "",store_video(video,c) if video else "",store_photo(thumb,c) if thumb else "",gid,int(time.time()*1000)))
     out={"ok":True,"id":cur.lastrowid}
    elif a=="saveToggle":
     kind=clean_kind(d.get("kind")); tid=int_id(d.get("target")); target_owner(kind,tid); ck=canon_kind(kind)
     if c.execute("SELECT 1 FROM saved WHERE uid=? AND kind=? AND target=?",(me,ck,tid)).fetchone():
      c.execute("DELETE FROM saved WHERE uid=? AND kind=? AND target=?",(me,ck,tid)); out={"ok":True,"saved":False}
     else:
      c.execute("INSERT INTO saved(uid,kind,target,ts) VALUES(?,?,?,?)",(me,ck,tid,int(time.time()*1000))); out={"ok":True,"saved":True}
    elif a=="saved":
     # v19: 3 consultas en total (antes ~6 por guardado).
     svs=c.execute("SELECT kind,target,ts FROM saved WHERE uid=? ORDER BY ts DESC LIMIT 50",(me,)).fetchall()
     post_ids=[sv[1] for sv in svs if sv[0]=="post"]; photo_ids=[sv[1] for sv in svs if sv[0]!="post"]
     by_post={}; by_photo={}
     if post_ids:
      ph=",".join("?"*len(post_ids))
      for x in enrich_many("post",c.execute(f"SELECT p.*,u.name uname,u.photo uphoto FROM posts p JOIN users u ON u.id=p.uid WHERE p.id IN ({ph})",post_ids).fetchall()): by_post[x["id"]]=x
     if photo_ids:
      ph=",".join("?"*len(photo_ids))
      for x in enrich_many("photo",c.execute(f"SELECT p.*,u.name uname,u.photo uphoto FROM photos p JOIN users u ON u.id=p.uid WHERE p.id IN ({ph})",photo_ids).fetchall()): by_photo[x["id"]]=x
     items=[]; posts=[]; photos=[]
     for sv in svs:
      x=by_post.get(sv[1]) if sv[0]=="post" else by_photo.get(sv[1])
      if not x: continue
      x=dict(x); x["kind"]=("video" if x.get("video") else "post") if sv[0]=="post" else "photo"; x["saved_ts"]=sv[2]
      items.append(x); (posts if sv[0]=="post" else photos).append(x)
     out={"saved":items,"posts":posts,"photos":photos}
    elif a=="searchAll":
     q=clean_text(d.get("q",""),80).replace("%","").replace("_","")
     if not q: out={"people":[],"groups":[],"posts":[],"photos":[],"videos":[]}
     else:
      like="%"+q+"%"
      people=[]; _prows=c.execute("SELECT id,name,bio,city,country,status,photo,last_seen FROM users WHERE name LIKE ? OR city LIKE ? ORDER BY name LIMIT 15",(like,like)).fetchall()
      _fol={r[0] for r in c.execute("SELECT b FROM follows WHERE a=?",(me,)).fetchall()}
      for r in _prows:
       x=add_online(dict(r)); x["following"]=r["id"] in _fol; people.append(x)
      grows=c.execute("SELECT g.*,u.name uname,u.photo uphoto,(SELECT COUNT(*) FROM group_members m WHERE m.group_id=g.id) members,EXISTS(SELECT 1 FROM group_members m2 WHERE m2.group_id=g.id AND m2.uid=?) joined FROM onda_groups g JOIN users u ON u.id=g.creator WHERE g.name LIKE ? OR g.topic LIKE ? OR g.description LIKE ? ORDER BY g.ts DESC LIMIT 15",(me,like,like,like)).fetchall()
      prows=c.execute("SELECT p.*,u.name uname,u.photo uphoto FROM posts p JOIN users u ON u.id=p.uid WHERE p.text LIKE ? ORDER BY p.ts DESC LIMIT 15",(like,)).fetchall()
      phrows=c.execute("SELECT p.*,u.name uname,u.photo uphoto FROM photos p JOIN users u ON u.id=p.uid WHERE p.caption LIKE ? ORDER BY p.ts DESC LIMIT 15",(like,)).fetchall()
      vrows=c.execute("SELECT p.*,u.name uname,u.photo uphoto FROM posts p JOIN users u ON u.id=p.uid WHERE COALESCE(p.video,'')<>'' AND p.text LIKE ? ORDER BY p.ts DESC LIMIT 15",(like,)).fetchall()
      out={"people":people,"groups":[group_dict(r) for r in grows],
           "posts":enrich_many("post",prows),"photos":enrich_many("photo",phrows),
           "videos":enrich_many("post",vrows)}
    elif a in ("callStart","callPoll","callAnswer","callIce","callEnd","callState"):
     # Señalización WebRTC en memoria, solo entre los dos participantes.
     with CALL_LOCK:
      now=time.time(); _call_cleanup(now)
      if a=="callPoll":
       events=[{k:v for k,v in e.items() if k!="_exp"} for e in CALL_EVENTS.pop(me,[])]
       out={"ok":True,"events":events}
      elif a=="callStart":
       to=int_id(d.get("to"),"Destinatario no válido")
       if to==me: raise ValueError("No puedes llamarte a ti mismo")
       peer=c.execute("SELECT name,photo FROM users WHERE id=?",(to,)).fetchone()
       if not peer: raise ValueError("Usuario no encontrado")
       if blocked_between(to): raise ValueError("No puedes llamar a esta persona (bloqueo activo)")
       if not can_access(c,me,to,"privacy_call"): raise ValueError("Esta persona no acepta llamadas de quien no es su gente")
       offer=clean_payload(d.get("offer"),20000,"la oferta de llamada")
       video=bool(d.get("video"))
       for call in CALLS.values():
        if call["state"]!="ended" and me in (call["caller"],call["callee"]): raise ValueError("Ya tienes una llamada en curso")
        if call["state"]!="ended" and to in (call["caller"],call["callee"]): raise ValueError("Esa persona está en otra llamada")
       mine=c.execute("SELECT name,photo FROM users WHERE id=?",(me,)).fetchone()
       cid=secrets.token_hex(8)
       CALLS[cid]={"id":cid,"caller":me,"callee":to,"video":video,"offer":offer,"answer":None,
                   "state":"ringing","created":now,"lastActivity":now}
       notify(c,to,me,"te está llamando"+(" por videollamada" if video else ""),"calls")
       _call_push(to,{"type":"incoming","call":cid,"from":me,"uname":mine[0] if mine else "?",
                      "uphoto":mine[1] if mine else "","video":video,"offer":offer})
       out={"ok":True,"call":cid,"id":cid,"state":"ringing","to":to,"video":video}
      else:
       cid=str(d.get("call","")).strip()
       call=CALLS.get(cid)
       if not call: raise ValueError("Llamada no encontrada o caducada")
       if me not in (call["caller"],call["callee"]): raise ValueError("No participas en esa llamada")
       other=call["callee"] if me==call["caller"] else call["caller"]
       if a=="callAnswer":
        if call["state"]=="ended": raise ValueError("La llamada ya terminó")
        if me!=call["callee"]: raise ValueError("Solo quien recibe la llamada puede contestar")
        answer=clean_payload(d.get("answer"),20000,"la respuesta de llamada")
        call["answer"]=answer; call["state"]="active"; call["lastActivity"]=now
        _call_push(other,{"type":"answer","call":cid,"from":me,"answer":answer})
        out={"ok":True,"call":cid,"state":"active"}
       elif a=="callIce":
        if call["state"]=="ended": raise ValueError("La llamada ya terminó")
        candidate=clean_payload(d.get("candidate"),4000,"el candidato ICE")
        call["lastActivity"]=now
        _call_push(other,{"type":"ice","call":cid,"from":me,"candidate":candidate})
        out={"ok":True,"call":cid,"state":call["state"]}
       elif a=="callEnd":
        if call["state"]!="ended":
         call["state"]="ended"; call["endedAt"]=now; call["endReason"]="ended"; call["lastActivity"]=now
         _call_push(other,{"type":"end","call":cid,"from":me,"reason":"ended"})
        out={"ok":True,"call":cid,"state":"ended"}
       else:  # callState
        out={"ok":True,"call":cid,"state":call["state"],"caller":call["caller"],"callee":call["callee"],
             "video":call["video"],"offer":call["offer"],"answer":call["answer"],
             "created":int(call["created"]*1000)}
    else:
     # Directos en memoria: host + hasta 20 espectadores, señalización relay.
     with LIVE_LOCK:
      now=time.time(); _live_cleanup(now)
      if a=="liveCreate":
       title=clean_text(d.get("title",""),120) or "Directo"
       for lv in LIVES.values():
        if lv["active"] and lv["host"]==me:
         out={"ok":True,"live":lv["id"],"code":lv["id"],"id":lv["id"],"host":me,"existing":True,"state":live_public(lv)}
         break
       else:
        mine=c.execute("SELECT name,photo FROM users WHERE id=?",(me,)).fetchone()
        lid=secrets.token_hex(4).upper()
        while lid in LIVES: lid=secrets.token_hex(4).upper()
        lv={"id":lid,"host":me,"hostName":mine[0] if mine else "?","hostPhoto":mine[1] if mine else "",
            "title":title,"active":True,"createdMs":int(now*1000),"hostSeen":now,"viewers":{},
            "comments":[],"reactions":[],"seq":0,"events":{},"commentTimes":{},"lastReact":{},"speakers":set(),"speakRequests":{},"banned":set()}
        LIVES[lid]=lv
        out={"ok":True,"live":lid,"code":lid,"id":lid,"host":me,"title":title,"state":live_public(lv)}
      elif a=="liveList":
       out={"lives":[live_public(lv) for lv in sorted(LIVES.values(),key=lambda x:-x["createdMs"]) if lv["active"]]}
      else:
       lid=str(d.get("live","")).strip().upper()
       lv=LIVES.get(lid)
       if not lv: raise ValueError("Directo no encontrado o terminado")
       is_host=(me==lv["host"]); is_viewer=(me in lv["viewers"])
       if a=="liveJoin":
        if not lv["active"]: raise ValueError("Ese directo ya terminó")
        if me in lv.get("banned",set()): raise ValueError("El anfitrión te ha expulsado de este directo")
        if is_host:
         lv["hostSeen"]=now; out={"ok":True,"live":lid,"role":"host","state":live_public(lv)}
        elif is_viewer:
         lv["viewers"][me]["seen"]=now; out={"ok":True,"live":lid,"role":"viewer","state":live_public(lv)}
        else:
         if len(lv["viewers"])>=LIVE_MAX_VIEWERS: raise ValueError(f"Directo completo (máximo {LIVE_MAX_VIEWERS} espectadores)")
         mine=c.execute("SELECT name,photo FROM users WHERE id=?",(me,)).fetchone()
         lv["viewers"][me]={"uid":me,"name":mine[0] if mine else "?","photo":mine[1] if mine else "","joined":int(now*1000),"seen":now}
         _live_push(lv,lv["host"],{"type":"viewer-joined","live":lid,"from":me,"uname":lv["viewers"][me]["name"]})
         out={"ok":True,"live":lid,"role":"viewer","viewerCount":len(lv["viewers"]),"state":live_public(lv)}
       elif a=="liveEnd":
        if not is_host: raise ValueError("Solo quien creó el directo puede terminarlo")
        if lv["active"]:
         lv["active"]=False; lv["endedAt"]=now; lv["endReason"]="ended"
         for uid in list(lv["viewers"]): _live_push(lv,uid,{"type":"end","live":lid,"from":me,"reason":"ended"})
        out={"ok":True,"live":lid,"active":False,"state":live_public(lv)}
       elif a=="liveLeave":
        if is_host:
         if lv["active"]:
          lv["active"]=False; lv["endedAt"]=now; lv["endReason"]="ended"
          for uid in list(lv["viewers"]): _live_push(lv,uid,{"type":"end","live":lid,"from":me,"reason":"ended"})
         out={"ok":True,"live":lid,"active":False}
        elif is_viewer:
         del lv["viewers"][me]; lv.get("speakers",set()).discard(me); lv.get("speakRequests",{}).pop(me,None)
         _live_push(lv,lv["host"],{"type":"viewer-left","live":lid,"from":me})
         out={"ok":True,"live":lid,"viewerCount":len(lv["viewers"])}
        else: out={"ok":True,"live":lid}
       else:
        if not (is_host or is_viewer): raise ValueError("Únete al directo primero")
        if is_host: lv["hostSeen"]=now
        elif is_viewer: lv["viewers"][me]["seen"]=now
        if a=="liveState":
         since=d.get("since")
         if since is not None:
          if isinstance(since,bool): raise ValueError("since no válido")
          try: since=int(since)
          except Exception: raise ValueError("since no válido")
         state=live_public(lv,since)
         out=dict(state); out["ok"]=True; out["state"]=state
        elif a=="livePoll":
         out={"ok":True,"live":lid,"events":lv["events"].pop(me,[])}
        elif a=="liveComment":
         if not lv["active"]: raise ValueError("Ese directo ya terminó")
         text=clean_text(d.get("text",""),300,required=True,label="un comentario")
         times=[t for t in lv["commentTimes"].get(me,[]) if now-t<10]
         if times and now-times[-1]<1: raise ValueError("Vas muy rápido. Espera un segundo (anti-spam)")
         if len(times)>=5: raise ValueError("Vas muy rápido. Espera unos segundos (anti-spam)")
         times.append(now); lv["commentTimes"][me]=times
         mine=c.execute("SELECT name,photo FROM users WHERE id=?",(me,)).fetchone()
         lv["seq"]+=1
         comment={"seq":lv["seq"],"uid":me,"uname":mine[0] if mine else "?","uphoto":mine[1] if mine else "","text":text,"ts":int(now*1000)}
         lv["comments"].append(comment); lv["comments"]=lv["comments"][-200:]
         out={"ok":True,"live":lid,"comment":comment,"seq":lv["seq"]}
        elif a=="liveReact":
         if not lv["active"]: raise ValueError("Ese directo ya terminó")
         reaction=str(d.get("reaction","")).strip()
         if reaction not in LIVE_EMOJIS: raise ValueError("Reacción no válida")
         if now-lv["lastReact"].get(me,0)<0.3: raise ValueError("Vas muy rápido (anti-spam)")
         lv["lastReact"][me]=now; lv["seq"]+=1
         item={"seq":lv["seq"],"uid":me,"reaction":reaction,"ts":int(now*1000)}
         lv["reactions"].append(item); lv["reactions"]=lv["reactions"][-200:]
         out={"ok":True,"live":lid,"reaction":item,"seq":lv["seq"]}
        elif a=="liveRequestSpeak":
         if not lv["active"]: raise ValueError("Ese directo ya terminó")
         if is_host: raise ValueError("Ya eres el anfitrión")
         if me in lv.get("speakers",set()): out={"ok":True,"live":lid,"speaker":True,"state":live_public(lv)}
         else:
          mine=c.execute("SELECT name,photo FROM users WHERE id=?",(me,)).fetchone()
          lv.setdefault("speakRequests",{})[me]={"uid":me,"name":mine[0] if mine else "?","photo":mine[1] if mine else "","ts":int(now*1000)}
          _live_push(lv,lv["host"],{"type":"speak-request","live":lid,"from":me,"uname":lv["speakRequests"][me]["name"]})
          out={"ok":True,"live":lid,"requested":True,"state":live_public(lv)}
        elif a=="liveSpeakDecision":
         uid=int_id(d.get("uid"),"Persona no válida"); accept=bool(d.get("accept"))
         if not is_host and not (uid==me and not accept): raise ValueError("Solo el anfitrión puede aceptar invitados")
         if uid not in lv["viewers"]: raise ValueError("Esa persona ya no está en el directo")
         lv.setdefault("speakRequests",{}).pop(uid,None)
         if accept:
          if len(lv.get("speakers",set()))>=2: raise ValueError("Máximo 2 invitados hablando a la vez")
          lv.setdefault("speakers",set()).add(uid)
         else: lv.get("speakers",set()).discard(uid)
         _live_push(lv,uid,{"type":"speak-decision","live":lid,"from":me,"accept":accept})
         out={"ok":True,"live":lid,"state":live_public(lv)}
        elif a=="liveKick":
         if not is_host: raise ValueError("Solo el anfitrión puede expulsar")
         uid=int_id(d.get("uid"),"Persona no válida")
         if uid==me: raise ValueError("No puedes expulsarte a ti mismo")
         lv["viewers"].pop(uid,None); lv.get("speakers",set()).discard(uid); lv.get("speakRequests",{}).pop(uid,None); lv.setdefault("banned",set()).add(uid)
         _live_push(lv,uid,{"type":"kicked","live":lid,"from":me})
         out={"ok":True,"live":lid,"state":live_public(lv)}
        elif a=="liveSignal":
         if not lv["active"]: raise ValueError("Ese directo ya terminó")
         signal=clean_payload(d.get("signal"),20000,"la señal del directo")
         to_raw=d.get("to")
         to=lv["host"] if str(to_raw).strip().lower()=="host" else int_id(to_raw,"Destinatario no válido")
         if to==me: raise ValueError("No puedes enviarte la señal a ti mismo")
         if to!=lv["host"] and to not in lv["viewers"]: raise ValueError("Esa persona no está en el directo")
         _live_push(lv,to,{"type":"signal","live":lid,"from":me,"signal":signal})
         out={"ok":True,"live":lid}
        else: raise ValueError("Acción no válida")
   elif a in ("createInvite","myInvites","revokeInvite","inviteInfo","getPrivacy","setPrivacy","getNotifPrefs","setNotifPrefs","exportData","deleteAccount","myReports","moderationList","moderationResolve","backupInfo","registerPushToken","unregisterPushToken","pushStatus","resetPassword","requestEmailVerify","confirmEmailVerify","regenerateRecovery","createPoll","polls","votePoll","createEvent","events","rsvpEvent","createTicket","myTickets","setLang","leaderboards","badges","setFrame"):
    if a=="resetPassword":
     email=str(d.get("email","")).strip().lower(); code=str(d.get("code","")).strip().upper(); newp=str(d.get("new",""))
     if len(newp)<6: raise ValueError("Contraseña nueva mínimo 6")
     r=c.execute("SELECT id,recovery_hash FROM users WHERE email=?",(email,)).fetchone()
     if not r or not r[1] or not hmac.compare_digest(hashlib.sha256(code.encode()).hexdigest(),r[1]): raise ValueError("Correo o código de recuperación incorrectos")
     salt=secrets.token_hex(16); recovery="MONSTRUITO-"+"-".join(secrets.token_hex(2).upper() for _ in range(3))
     c.execute("UPDATE users SET salt=?,hash=?,recovery_hash=? WHERE id=?",(salt,pw(salt,newp),hashlib.sha256(recovery.encode()).hexdigest(),r[0]))
     c.execute("DELETE FROM tokens WHERE uid=?",(r[0],))
     out={"ok":True,"recoveryCode":recovery}
    elif a=="inviteInfo":
     code=str(d.get("code","")).strip().upper()[:32]
     inv=c.execute("SELECT i.code,i.uid,i.kind,i.target,i.uses,i.max_uses,i.expires,u.name,u.photo FROM invites i JOIN users u ON u.id=i.uid WHERE i.code=?",(code,)).fetchone()
     if not inv: raise ValueError("Invitación no encontrada")
     if inv[6] and inv[6]<=int(time.time()*1000): raise ValueError("Esta invitación ha caducado")
     if inv[5] and inv[4]>=inv[5]: raise ValueError("Esta invitación ya se ha usado el máximo de veces")
     extra={}
     if inv[2]=="group" and str(inv[3]).isdigit():
      g=c.execute("SELECT name FROM onda_groups WHERE id=?",(int(inv[3]),)).fetchone(); extra={"groupName":g[0] if g else ""}
     out={"ok":True,"code":inv[0],"kind":inv[2],"target":inv[3],"inviter":inv[7],"inviterPhoto":inv[8],**extra}
    else:
     need()
     if a=="createInvite":
      kind=str(d.get("kind","app")).strip().lower(); target=str(d.get("target","")).strip()[:40]
      if kind not in ("app","group","room","game","poker"): raise ValueError("Tipo de invitación no válido")
      if kind=="group":
       if not target.isdigit() or not c.execute("SELECT 1 FROM group_members WHERE group_id=? AND uid=?",(int(target),me)).fetchone(): raise ValueError("Únete al grupo para invitar a él")
      if kind=="room": target=clean_room(target)
      days=int(d.get("days") or 30); days=max(1,min(365,days))
      code="MONSTRUITO-"+"".join(secrets.choice("ABCDEFGHJKMNPQRSTUVWXYZ23456789") for _ in range(6))
      while c.execute("SELECT 1 FROM invites WHERE code=?",(code,)).fetchone():
       code="MONSTRUITO-"+"".join(secrets.choice("ABCDEFGHJKMNPQRSTUVWXYZ23456789") for _ in range(6))
      exp=int(time.time()*1000)+days*86400000
      c.execute("INSERT INTO invites(code,uid,kind,target,uses,max_uses,expires,ts) VALUES(?,?,?,?,0,0,?,?)",(code,me,kind,target,exp,int(time.time()*1000)))
      base=self.public_base(); out={"ok":True,"code":code,"kind":kind,"target":target,"expires":exp,"url":base+"/invite/"+code,"qrUrl":base+"/qr?code="+code}
     elif a=="myInvites":
      base=self.public_base()
      out={"invites":[{"code":r[0],"kind":r[1],"target":r[2],"uses":r[3],"expires":r[4],"url":base+"/invite/"+r[0],"qrUrl":base+"/qr?code="+r[0]} for r in c.execute("SELECT code,kind,target,uses,expires FROM invites WHERE uid=? ORDER BY ts DESC LIMIT 50",(me,)).fetchall()]}
     elif a=="revokeInvite":
      cur=c.execute("DELETE FROM invites WHERE code=? AND uid=?",(str(d.get("code","")).strip().upper(),me))
      if not cur.rowcount: raise ValueError("Invitación no encontrada")
      out={"ok":True}
     elif a=="getPrivacy":
      r=c.execute("SELECT privacy_profile,privacy_write,privacy_call,privacy_photos FROM users WHERE id=?",(me,)).fetchone()
      out={"privacy":{"profile":r[0] or "public","write":r[1] or "everyone","call":r[2] or "everyone","photos":r[3] or "everyone"}}
     elif a=="setPrivacy":
      prof=str(d.get("profile","public")); write=str(d.get("write","everyone")); call=str(d.get("call","everyone")); photos=str(d.get("photos","everyone"))
      if prof not in ("public","followers","private"): raise ValueError("Perfil: public, followers o private")
      for v in (write,call,photos):
       if v not in ("everyone","followers","nobody"): raise ValueError("Opción de privacidad no válida")
      c.execute("UPDATE users SET privacy_profile=?,privacy_write=?,privacy_call=?,privacy_photos=? WHERE id=?",(prof,write,call,photos,me))
      out={"ok":True,"privacy":{"profile":prof,"write":write,"call":call,"photos":photos}}
     elif a=="getNotifPrefs":
      _p=notif_prefs_of(c,me)
      try:
       _raw=json.loads((c.execute("SELECT notif_prefs FROM users WHERE id=?",(me,)).fetchone() or ["{}"])[0] or "{}")
       _p["quietFrom"]=_raw.get("quietFrom"); _p["quietTo"]=_raw.get("quietTo")
      except Exception: pass
      out={"prefs":_p,"types":list(NOTIF_TYPES)}
     elif a=="setNotifPrefs":
      prefs=d.get("prefs") or {}
      if not isinstance(prefs,dict): raise ValueError("Ajustes no válidos")
      clean={k:bool(prefs.get(k,True)) for k in NOTIF_TYPES}
      for _qk in ("quietFrom","quietTo"):
       _qv=prefs.get(_qk)
       clean[_qk]=int(_qv) if isinstance(_qv,int) and 0<=_qv<=23 else None
      c.execute("UPDATE users SET notif_prefs=? WHERE id=?",(json.dumps(clean),me)); out={"ok":True,"prefs":clean}
     elif a=="exportData":
      def rows(sql,params):
       return [dict(r) for r in c.execute(sql,params).fetchall()]
      def slim(x):
       if isinstance(x,dict): return {k:("[archivo guardado en Monstruito, "+str(len(v))+" caracteres]" if isinstance(v,str) and ((v.startswith("data:") and len(v)>500) or v.startswith(MEDIA_PREFIX)) else slim(v)) for k,v in x.items() if k not in ("salt","hash","recovery_hash","verify_code_hash","token")}
       if isinstance(x,list): return [slim(i) for i in x]
       return x
      data={"exportedAt":int(time.time()*1000),"service":"monstruito","version":29,"fcmClient":True,"mascot":True,
       "me":slim(rows("SELECT * FROM users WHERE id=?",(me,))),
       "posts":slim(rows("SELECT * FROM posts WHERE uid=? ORDER BY id",(me,))),
       "photos":slim(rows("SELECT * FROM photos WHERE uid=? ORDER BY id",(me,))),
       "albums":rows("SELECT * FROM albums WHERE uid=?",(me,)),
       "comments":rows("SELECT * FROM comments WHERE uid=? ORDER BY id",(me,)),
       "messagesSent":slim(rows("SELECT * FROM msgs WHERE frm=? ORDER BY id",(me,))),
       "messagesReceived":slim(rows("SELECT * FROM msgs WHERE tou=? ORDER BY id",(me,))),
       "chatMessages":slim(rows("SELECT * FROM chat_msgs WHERE uid=? ORDER BY id",(me,))),
       "stories":slim(rows("SELECT * FROM stories WHERE uid=?",(me,))),
       "groups":rows("SELECT g.* FROM onda_groups g JOIN group_members m ON m.group_id=g.id WHERE m.uid=?",(me,)),
       "saved":rows("SELECT * FROM saved WHERE uid=?",(me,)),
       "invites":rows("SELECT code,kind,target,uses,expires,ts FROM invites WHERE uid=?",(me,)),
       "note":"Las fotos/vídeos/archivos grandes se referencian por su clave/URL en Monstruito; descárgalos desde la app. Esta copia es tuya, guárdala en un sitio seguro."}
      out={"ok":True,"data":data}
     elif a=="deleteAccount":
      r=c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone()
      if not hmac.compare_digest(pw(r["salt"],str(d.get("pass",""))),r["hash"]): raise ValueError("Contraseña incorrecta. No se ha borrado nada")
      if str(d.get("confirm","")).strip().upper()!="BORRAR": raise ValueError("Escribe BORRAR para confirmar")
      for tbl,col in (("posts","photo"),("posts","video"),("posts","thumb"),("photos","photo"),("stories","photo"),("stories","video"),("stories","thumb"),("msgs","attach_data"),("chat_msgs","attach_data")):
       q=f"SELECT {col} FROM {tbl} WHERE uid=?" if tbl not in ("msgs",) else f"SELECT {col} FROM msgs WHERE frm=?"
       for row in c.execute(q,(me,)).fetchall(): pending_deletes.append(row[0])
      pending_deletes.append(r["photo"])
      for sql in ("DELETE FROM tokens WHERE uid=?","DELETE FROM notifs WHERE uid=? OR frm=?",
                  "DELETE FROM msgs WHERE frm=? OR tou=?","DELETE FROM chat_msgs WHERE uid=?",
                  "DELETE FROM comments WHERE uid=?","DELETE FROM reactions WHERE uid=?",
                  "DELETE FROM likes WHERE uid=?","DELETE FROM follows WHERE a=? OR b=?",
                  "DELETE FROM blocks WHERE a=? OR b=?","DELETE FROM saved WHERE uid=?",
                  "DELETE FROM stories WHERE uid=?","DELETE FROM photos WHERE uid=?",
                  "DELETE FROM albums WHERE uid=?","DELETE FROM posts WHERE uid=? OR wall=?",
                  "DELETE FROM group_members WHERE uid=?","DELETE FROM invites WHERE uid=?",
                  "DELETE FROM poker_chips WHERE uid=?","DELETE FROM chat_presence WHERE uid=?",
                  "DELETE FROM msg_reactions WHERE uid=?","DELETE FROM users WHERE id=?"):
       c.execute(sql,(me,me) if sql.count("?")==2 else (me,))
      out={"ok":True,"deleted":True}
     elif a=="myReports":
      out={"reports":[{"kind":"user","id":r[0],"reported":r[1],"reason":r[2],"status":r[3] or "open","ts":r[4]} for r in c.execute("SELECT id,reported,reason,status,ts FROM user_reports WHERE reporter=? ORDER BY ts DESC",(me,)).fetchall()]}
     elif a in ("moderationList","moderationResolve"):
      if not is_admin(c,me): raise ValueError("Solo la administración de Monstruito puede revisar reportes. Configura MONSTRUITO_ADMIN_EMAILS en Render")
      if a=="moderationList":
       out={"userReports":[{"id":r[0],"reporter":r[1],"reported":r[2],"reason":r[3],"status":r[4] or "open","ts":r[5]} for r in c.execute("SELECT id,reporter,reported,reason,status,ts FROM user_reports ORDER BY ts DESC LIMIT 100").fetchall()],
            "chatReports":[{"id":r[0],"msg":r[1],"reporter":r[2],"reason":r[3],"status":r[4] or "open","ts":r[5]} for r in c.execute("SELECT id,msg,reporter,reason,status,ts FROM chat_reports ORDER BY ts DESC LIMIT 100").fetchall()]}
      else:
       kind=str(d.get("kind","user")); rid=int_id(d.get("id")); status=str(d.get("status","resolved"))
       if status not in ("open","resolved","dismissed"): raise ValueError("Estado no válido")
       tbl="user_reports" if kind=="user" else "chat_reports"
       cur=c.execute(f"UPDATE {tbl} SET status=?,reviewed_ts=? WHERE id=?",(status,int(time.time()*1000),rid))
       if not cur.rowcount: raise ValueError("Reporte no encontrado")
       out={"ok":True,"status":status}
     elif a=="registerPushToken":
      tok=str(d.get("pushToken","")).strip()[:500]
      if len(tok)<20: raise ValueError("Token push no válido")
      c.execute("INSERT OR IGNORE INTO push_tokens(uid,token,platform,ts) VALUES(?,?,?,?)",(me,tok,str(d.get("platform","android"))[:30],int(time.time()*1000)))
      out={"ok":True,"fcm":fcm_configured()}
     elif a=="unregisterPushToken":
      c.execute("DELETE FROM push_tokens WHERE uid=? AND token=?",(me,str(d.get("pushToken","")).strip()[:500])); out={"ok":True}
     elif a=="pushStatus":
      out={"ok":True,"fcmConfigured":fcm_configured(),"devices":c.execute("SELECT COUNT(*) FROM push_tokens WHERE uid=?",(me,)).fetchone()[0],
       "how":"Con la APK v11 el aviso llega con la app cerrada mediante el servicio en segundo plano de Monstruito (permiso de notificaciones Android 13+). La APK v27 ya lleva FCM cliente; el envío real requiere además la credencial en Render (env FCM_SERVICE_ACCOUNT_JSON o Secret File firebase-service-account.json). Hasta probarlo en tu teléfono no se afirma."}
     elif a=="resetPassword":
      email=str(d.get("email","")).strip().lower(); code=str(d.get("code","")).strip().upper(); newp=str(d.get("new",""))
      if len(newp)<6: raise ValueError("Contraseña nueva mínimo 6")
      r=c.execute("SELECT id,recovery_hash FROM users WHERE email=?",(email,)).fetchone()
      if not r or not r[1] or not hmac.compare_digest(hashlib.sha256(code.encode()).hexdigest(),r[1]): raise ValueError("Correo o código de recuperación incorrectos")
      salt=secrets.token_hex(16); recovery="MONSTRUITO-"+"-".join(secrets.token_hex(2).upper() for _ in range(3))
      c.execute("UPDATE users SET salt=?,hash=?,recovery_hash=? WHERE id=?",(salt,pw(salt,newp),hashlib.sha256(recovery.encode()).hexdigest(),r[0]))
      c.execute("DELETE FROM tokens WHERE uid=?",(r[0],))
      out={"ok":True,"recoveryCode":recovery}
     elif a=="regenerateRecovery":
      r=c.execute("SELECT salt,hash FROM users WHERE id=?",(me,)).fetchone()
      if not hmac.compare_digest(pw(r[0],str(d.get("pass",""))),r[1]): raise ValueError("Contraseña incorrecta")
      recovery="MONSTRUITO-"+"-".join(secrets.token_hex(2).upper() for _ in range(3))
      c.execute("UPDATE users SET recovery_hash=? WHERE id=?",(hashlib.sha256(recovery.encode()).hexdigest(),me))
      out={"ok":True,"recoveryCode":recovery}
     elif a=="requestEmailVerify":
      r=c.execute("SELECT email,email_verified FROM users WHERE id=?",(me,)).fetchone()
      if r[1]: out={"ok":True,"verified":True}
      else:
       code="".join(secrets.choice("0123456789") for _ in range(6))
       c.execute("UPDATE users SET verify_code_hash=?,verify_expires=? WHERE id=?",(hashlib.sha256(code.encode()).hexdigest(),int(time.time()*1000)+1800000,me))
       sent=send_email(r[0],"Tu código de Monstruito","Tu código de verificación de Monstruito es "+code+". Caduca en 30 minutos.")
       out={"ok":True,"verified":False,"emailSent":sent,"how":"Código enviado a tu correo" if sent else "El servidor no tiene correo SMTP configurado todavía; tu cuenta funciona igual sin verificar. Configura SMTP_HOST/SMTP_USER/SMTP_PASS/SMTP_FROM en Render para activar el envío."}
     elif a=="confirmEmailVerify":
      r=c.execute("SELECT verify_code_hash,verify_expires FROM users WHERE id=?",(me,)).fetchone()
      code=str(d.get("code","")).strip()
      if not r[0] or r[1]<int(time.time()*1000) or not hmac.compare_digest(hashlib.sha256(code.encode()).hexdigest(),r[0]): raise ValueError("Código incorrecto o caducado")
      c.execute("UPDATE users SET email_verified=1,verify_code_hash='' WHERE id=?",(me,)); out={"ok":True,"verified":True}
     elif a=="setLang":
      lang=str(d.get("lang","es"))
      if lang not in ("es","es-MX","en"): raise ValueError("Idioma no válido")
      c.execute("UPDATE users SET lang=? WHERE id=?",(lang,me)); out={"ok":True,"lang":lang}
     elif a=="createPoll":
      q=clean_text(d.get("question",""),200,required=True,label="una pregunta")
      opts=[clean_text(x,80,required=True,label="una opción") for x in (d.get("options") or [])][:6]
      if len(opts)<2: raise ValueError("Pon al menos 2 opciones")
      cur=c.execute("INSERT INTO polls(uid,question,options,group_id,ts) VALUES(?,?,?,?,?)",(me,q,json.dumps(opts),int(d.get("group") or 0),int(time.time()*1000)))
      out={"ok":True,"id":cur.lastrowid}
     elif a=="polls":
      rows=c.execute("SELECT p.*,u.name uname,u.photo uphoto FROM polls p JOIN users u ON u.id=p.uid ORDER BY p.id DESC LIMIT 15").fetchall()
      votes_by={}
      if rows:
       ids=[r["id"] for r in rows]; ph=",".join("?"*len(ids))
       for v in c.execute(f"SELECT poll,uid,choice FROM poll_votes WHERE poll IN ({ph})",ids).fetchall():
        votes_by.setdefault(v[0],[]).append(v)
      items=[]
      for r in rows:
       opts=json.loads(r["options"]); votes=[0]*len(opts); mine=None
       for v in votes_by.get(r["id"],[]):
        if 0<=v[2]<len(opts): votes[v[2]]+=1
        if v[1]==me: mine=v[2]
       x=dict(r); x["options"]=opts; x["votes"]=votes; x["total"]=sum(votes); x["myVote"]=mine; items.append(x)
      out={"polls":items}
     elif a=="votePoll":
      pid=int_id(d.get("poll")); choice=int(d.get("choice",-1))
      r=c.execute("SELECT options FROM polls WHERE id=?",(pid,)).fetchone()
      if not r: raise ValueError("Encuesta no encontrada")
      if not (0<=choice<len(json.loads(r[0]))): raise ValueError("Opción no válida")
      c.execute("INSERT INTO poll_votes(poll,uid,choice,ts) VALUES(?,?,?,?) ON CONFLICT(poll,uid) DO UPDATE SET choice=EXCLUDED.choice,ts=EXCLUDED.ts",(pid,me,choice,int(time.time()*1000)))
      out={"ok":True}
     elif a=="createEvent":
      title=clean_text(d.get("title",""),120,required=True,label="un título")
      starts=int(d.get("starts") or 0)
      if starts<int(time.time()*1000)-86400000: raise ValueError("Pon una fecha futura para la quedada")
      cur=c.execute("INSERT INTO onda_events(uid,title,description,place,starts,ts) VALUES(?,?,?,?,?,?)",(me,title,clean_text(d.get("description",""),1000),clean_text(d.get("place",""),200),starts,int(time.time()*1000)))
      c.execute("INSERT OR IGNORE INTO event_rsvp(event,uid,status,ts) VALUES(?,?,?,?)",(cur.lastrowid,me,"going",int(time.time()*1000)))
      out={"ok":True,"id":cur.lastrowid}
     elif a=="events":
      rows=c.execute("SELECT e.*,u.name uname,u.photo uphoto FROM onda_events e JOIN users u ON u.id=e.uid WHERE e.starts>=? ORDER BY e.starts LIMIT 30",(int(time.time()*1000)-86400000,)).fetchall()
      counts={}; mine_by={}; att_by={}
      if rows:
       ids=[r["id"] for r in rows]; ph=",".join("?"*len(ids))
       for v in c.execute(f"SELECT event,status,COUNT(*) FROM event_rsvp WHERE event IN ({ph}) GROUP BY event,status",ids).fetchall():
        counts.setdefault(v[0],{})[v[1]]=v[2]
       for v in c.execute(f"SELECT event,status FROM event_rsvp WHERE uid=? AND event IN ({ph})",[me]+ids).fetchall(): mine_by[v[0]]=v[1]
       for v in c.execute(f"SELECT r.event,u.id,u.name,u.photo FROM event_rsvp r JOIN users u ON u.id=r.uid WHERE r.status='going' AND r.event IN ({ph}) ORDER BY r.event LIMIT 360",ids).fetchall():
        lst=att_by.setdefault(v[0],[])
        if len(lst)<12: lst.append({"id":v[1],"name":v[2],"photo":v[3]})
      items=[]
      for r in rows:
       x=dict(r); cc=counts.get(r["id"],{})
       x["going"]=cc.get("going",0); x["maybe"]=cc.get("maybe",0); x["myRsvp"]=mine_by.get(r["id"])
       x["attendees"]=att_by.get(r["id"],[]); items.append(x)
      out={"events":items}
     elif a=="rsvpEvent":
      eid=int_id(d.get("event")); status=str(d.get("status","going"))
      if status not in ("going","maybe","no"): raise ValueError("Respuesta no válida")
      if not c.execute("SELECT 1 FROM onda_events WHERE id=?",(eid,)).fetchone(): raise ValueError("Quedada no encontrada")
      c.execute("INSERT INTO event_rsvp(event,uid,status,ts) VALUES(?,?,?,?) ON CONFLICT(event,uid) DO UPDATE SET status=EXCLUDED.status,ts=EXCLUDED.ts",(eid,me,status,int(time.time()*1000)))
      out={"ok":True,"status":status}
     elif a=="createTicket":
      subject=clean_text(d.get("subject",""),120,required=True,label="un asunto"); body=clean_text(d.get("body",""),2000,required=True,label="tu mensaje")
      cur=c.execute("INSERT INTO support_tickets(uid,subject,body,ts) VALUES(?,?,?,?)",(me,subject,body,int(time.time()*1000)))
      out={"ok":True,"id":cur.lastrowid}
     elif a=="myTickets":
      out={"tickets":[dict(r) for r in c.execute("SELECT * FROM support_tickets WHERE uid=? ORDER BY id DESC LIMIT 50",(me,)).fetchall()]}
     elif a=="setFrame":
      frame=str(d.get("frame",""))
      if frame not in ("","turquesa","coral","dorado","violeta","zombi"): raise ValueError("Marco no válido")
      c.execute("UPDATE users SET frame=? WHERE id=?",(frame,me)); out={"ok":True,"frame":frame}
     elif a=="leaderboards":
      zombie=[{"uid":r[0],"name":r[1],"photo":r[2],"bestWave":r[3],"bestScore":r[4]} for r in c.execute("SELECT z.uid,u.name,u.photo,z.best_wave,z.best_score FROM zombie_records z JOIN users u ON u.id=z.uid ORDER BY z.best_score DESC LIMIT 20").fetchall()]
      poker=[{"uid":r[0],"name":r[1],"photo":r[2],"chips":r[3]} for r in c.execute("SELECT p.uid,u.name,u.photo,p.chips FROM poker_chips p JOIN users u ON u.id=p.uid ORDER BY p.chips DESC LIMIT 20").fetchall()]
      social=[{"uid":r[0],"name":r[1],"photo":r[2],"followers":r[3],"posts":r[4]} for r in c.execute("SELECT u.id,u.name,u.photo,COALESCE(f.n,0) AS followers,COALESCE(p.n,0) AS nposts FROM users u LEFT JOIN (SELECT b,COUNT(*) n FROM follows GROUP BY b) f ON f.b=u.id LEFT JOIN (SELECT uid,COUNT(*) n FROM posts GROUP BY uid) p ON p.uid=u.id ORDER BY followers DESC,nposts DESC LIMIT 20").fetchall()]
      out={"zombie":zombie,"poker":poker,"social":social}
     elif a=="badges":
      uid=int(d.get("uid") or me)
      _st=c.execute("SELECT (SELECT COUNT(*) FROM posts WHERE uid=?) AS posts,(SELECT COUNT(*) FROM photos WHERE uid=?) AS photos,(SELECT COUNT(*) FROM follows WHERE b=?) AS followers,(SELECT COUNT(*) FROM group_members WHERE uid=?) AS groups",(uid,uid,uid,uid)).fetchone()
      stats={"posts":_st[0],"photos":_st[1],"followers":_st[2],"groups":_st[3]}
      zr=c.execute("SELECT best_wave,best_score FROM zombie_records WHERE uid=?",(uid,)).fetchone()
      stats["zombieWave"]=zr[0] if zr else 0; stats["zombieScore"]=zr[1] if zr else 0
      badges=[]
      if stats["posts"]>=1: badges.append({"id":"primera-publicacion","name":"Primera publicación","icon":"🌊"})
      if stats["posts"]>=10: badges.append({"id":"creador","name":"Creador en Monstruito","icon":"🎬"})
      if stats["photos"]>=10: badges.append({"id":"fotografo","name":"Fotógrafo","icon":"📷"})
      if stats["followers"]>=5: badges.append({"id":"popular","name":"Gente de Monstruito","icon":"👥"})
      if stats["groups"]>=1: badges.append({"id":"grupos","name":"En comunidad","icon":"🏠"})
      _inv=c.execute("SELECT COALESCE(SUM(uses),0) FROM invites WHERE uid=?",(me,)).fetchone()[0]
      if _inv>=1: badges.append({"id":"embajador","name":"Embajador Monstruito","icon":"🎁"})
      if stats["zombieWave"]>=3: badges.append({"id":"cazazombis","name":"Cazazombis","icon":"🧟"})
      if stats["zombieWave"]>=10: badges.append({"id":"superviviente","name":"Superviviente total","icon":"🏆"})
      out={"badges":badges,"stats":stats}
     elif a=="backupInfo":
      out={"ok":True,"persistent":USE_PG,"db":"postgres" if USE_PG else "sqlite","photoStorage":"r2" if USE_S3 else "db",
       "counts":{"users":c.execute("SELECT COUNT(*) FROM users").fetchone()[0],"posts":c.execute("SELECT COUNT(*) FROM posts").fetchone()[0],"photos":c.execute("SELECT COUNT(*) FROM photos").fetchone()[0]},
       "how":"Neon guarda copias y permite restaurar a un momento anterior desde su consola (Restore). El bucket B2/R2 guarda las fotos/vídeos; activa versionado en el bucket para recuperar borrados. Exporta también tus datos desde Ajustes > Privacidad y datos. No hay copia automática a otro sitio sin configurar eso en Neon/B2."}
   elif a in ("memories","adminStats"):
    need()
    if a=="adminStats":
     if not is_admin(c,me): raise ValueError("Solo la administración puede ver estadísticas")
     out={"users":c.execute("SELECT COUNT(*) FROM users").fetchone()[0],
      "posts":c.execute("SELECT COUNT(*) FROM posts").fetchone()[0],
      "messages":c.execute("SELECT COUNT(*) FROM msgs").fetchone()[0],
      "chat":c.execute("SELECT COUNT(*) FROM chat_msgs").fetchone()[0],
      "reportsPending":c.execute("SELECT COUNT(*) FROM user_reports WHERE COALESCE(status,'open') IN ('open','pending')").fetchone()[0]}
    else:
     now=int(time.time()*1000); year=365*86400000; week=7*86400000
     mem=c.execute("SELECT id,text,photo,ts FROM posts WHERE uid=? AND ts BETWEEN ? AND ? ORDER BY ts DESC LIMIT 5",(me,now-year-86400000,now-year+86400000)).fetchall()
     out={"memories":[dict(r) for r in mem],
      "week":{"posts":c.execute("SELECT COUNT(*) FROM posts WHERE uid=? AND ts>?",(me,now-week)).fetchone()[0],
              "messages":c.execute("SELECT COUNT(*) FROM msgs WHERE frm=? AND ts>?",(me,now-week)).fetchone()[0],
              "photos":c.execute("SELECT COUNT(*) FROM photos WHERE uid=? AND ts>?",(me,now-week)).fetchone()[0]}}
   elif a in ("muteUser","unmuteUser","mutedList"):
    need()
    if a=="mutedList":
     rows=c.execute("SELECT u.id,u.name,u.photo FROM mutes m JOIN users u ON u.id=m.b WHERE m.a=?",(me,)).fetchall()
     out={"muted":[dict(r) for r in rows]}
    else:
     uid=int_id(d.get("uid"))
     if uid==me: raise ValueError("No puedes silenciarte a ti")
     if a=="muteUser": c.execute("INSERT OR IGNORE INTO mutes VALUES(?,?)",(me,uid))
     else: c.execute("DELETE FROM mutes WHERE a=? AND b=?",(me,uid))
     out={"ok":True,"muted":a=="muteUser"}
   elif a in ("typing","msgReact","reportUser"):
    need()
    if a=="typing":
     if d.get("room"):
      room=clean_room(d.get("room")); typing_room(room,me); out={"ok":True,"room":room}
     elif d.get("uid"):
      uid=int_id(d.get("uid"))
      if not c.execute("SELECT 1 FROM users WHERE id=?",(uid,)).fetchone(): raise ValueError("Usuario no encontrado")
      typing_dm(me,uid); out={"ok":True,"uid":uid}
     else: raise ValueError("Indica uid (privado) o room (sala)")
    elif a=="reportUser":
     uid=int_id(d.get("uid")); reason=clean_text(d.get("reason",""),300)
     if uid==me: raise ValueError("No puedes reportarte a ti mismo")
     if not c.execute("SELECT 1 FROM users WHERE id=?",(uid,)).fetchone(): raise ValueError("Usuario no encontrado")
     c.execute("INSERT OR IGNORE INTO user_reports(reporter,reported,reason,ts) VALUES(?,?,?,?)",(me,uid,reason,int(time.time()*1000)))
     out={"ok":True,"reported":True}
    else:  # msgReact
     kind=str(d.get("kind","")).strip().lower(); tid=int_id(d.get("target"))
     reaction=str(d.get("reaction","")).strip()
     if reaction=="❤": reaction="❤️"
     if kind not in ("dm","chat"): raise ValueError("Tipo no válido (dm o chat)")
     if reaction not in MSG_REACTION_EMOJIS: raise ValueError("Reacción no válida")
     if kind=="dm":
      r=c.execute("SELECT frm,tou FROM msgs WHERE id=?",(tid,)).fetchone()
      if not r or me not in (r[0],r[1]): raise ValueError("Mensaje no encontrado en tus conversaciones")
      other=r[1] if r[0]==me else r[0]
      if blocked_between(other): raise ValueError("No puedes reaccionar (bloqueo activo)")
     else:
      r=c.execute("SELECT uid FROM chat_msgs WHERE id=?",(tid,)).fetchone()
      if not r: raise ValueError("Mensaje no encontrado")
      if r[0]!=me and blocked_between(r[0]): raise ValueError("No puedes reaccionar (bloqueo activo)")
     cur=c.execute("SELECT reaction FROM msg_reactions WHERE kind=? AND target=? AND uid=?",(kind,tid,me)).fetchone()
     if cur and cur[0]==reaction:
      c.execute("DELETE FROM msg_reactions WHERE kind=? AND target=? AND uid=?",(kind,tid,me)); active=None
     elif cur:
      c.execute("UPDATE msg_reactions SET reaction=? WHERE kind=? AND target=? AND uid=?",(reaction,kind,tid,me)); active=reaction
     else:
      c.execute("INSERT INTO msg_reactions(kind,target,uid,reaction) VALUES(?,?,?,?)",(kind,tid,me,reaction)); active=reaction
     reactions={}
     for row in c.execute("SELECT reaction,COUNT(*) FROM msg_reactions WHERE kind=? AND target=? GROUP BY reaction",(kind,tid)).fetchall():
      reactions[row[0]]=row[1]
     out={"ok":True,"reaction":active,"myReaction":active,"reactions":reactions}

   else: raise ValueError("Acción no válida")
   pending_deletes=[x for x in dict.fromkeys(pending_deletes) if x and media_refs(c,x)==0]
   c.commit(); c.close()
   for _k in pending_events: bump_event(_k)
   for _st in pending_deletes: delete_stored_photo(_st)
   self.sendj(out,known=known)
  except (BrokenPipeError,ConnectionResetError):
   return  # el móvil cortó la petición (sondeo largo); nada que responder
  except Exception as e:
   try:
    if c is not None: c.close()
   except Exception: pass
   if _is_conn_error(e):
    # v16: jamás el error técnico en inglés. Si la acción es segura, el
    # cliente reintenta solo (login incluido); si no, mensaje en español.
    print("DB conexión caída en",a,":",type(e).__name__,flush=True); _db_mark_down(type(e).__name__)
    self.sendj({"error":"Conexión interrumpida, reintentando…",
     "retry":a in SAFE_RETRY_ACTIONS},503)
   elif isinstance(e,AuthRequired):
    self.sendj({"error":str(e),"authRequired":True},401)
   elif isinstance(e,ValueError):
    self.sendj({"error":str(e)},400)
   else:
    traceback.print_exc()
    self.sendj({"error":"Algo ha fallado en el servidor. Inténtalo otra vez."},500)
if __name__=="__main__":
 # v21: PRIMERO abrir el puerto (Render detecta el servicio y /health
 # responde degradado), DESPUÉS init de Neon en segundo plano con backoff.
 # Antes init bloqueaba antes del bind y dos despliegues murieron sin puerto.
 port=int(os.environ.get("PORT","8765"))
 class _Srv(ThreadingHTTPServer):
  daemon_threads=True; request_queue_size=128; allow_reuse_address=True
 srv=_Srv(("0.0.0.0",port),H)
 print("Monstruito en",port,"(DB en segundo plano)",flush=True)
 threading.Thread(target=_db_supervisor,daemon=True).start()
 srv.serve_forever()
