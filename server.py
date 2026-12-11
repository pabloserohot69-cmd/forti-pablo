#!/usr/bin/env python3
# Forti backend seguro: PBKDF2, tokens aleatorios, consultas parametrizadas.
# Persistencia: si existe DATABASE_URL (postgres:// o postgresql://, ej. Neon) se usa
# Postgres persistente (cuentas/chat sobreviven a reinicios de Render).
# Sin DATABASE_URL se usa SQLite local (solo pruebas; en Render /tmp se borra).
# Fotos v7: si hay almacén S3-compatible configurado (Cloudflare R2 o Backblaze B2)
# las fotos nuevas van al bucket y en la DB queda solo la clave (forti-photo:<clave>);
# sin S3 se guardan como data URI base64 en la DB, como en v6. Las fotos antiguas
# base64 se siguen viendo en ambos modos. Claves S3 solo en variables de entorno
# del servidor (Render Environment), nunca en GitHub ni en la APK.
import os, json, sqlite3, hashlib, hmac, secrets, base64, time, math, random, threading, re, io, gzip
import urllib.request, urllib.error
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, quote
try:
 from PIL import Image
except Exception:
 Image=None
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
   if r.status not in (200,201,204): raise ValueError("El almacén de fotos rechazó la subida")
 except ValueError: raise
 except Exception: raise ValueError("No se pudo subir la foto al almacén. Inténtalo otra vez")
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
def photo_url(stored,base):
 # Convierte el marcador interno en URL visible; base64 antiguo pasa tal cual.
 if isinstance(stored,str) and stored.startswith(PHOTO_PREFIX):
  key=stored[len(PHOTO_PREFIX):]
  if S3_PUBLIC_BASE: return S3_PUBLIC_BASE+"/"+key
  return base+"/photo/"+key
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
    "turn":None,"turnDeadline":0,"acted":set(),"winners":[],"log":[],"emotes":[],"showdown":False}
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
def poker_tick(c,t):
 now=time.time()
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
_ID_TABLES={"users","posts","albums","photos","comments","msgs","notifs","chat_msgs","chat_reports"}
_PG_POOL=None
class _Pg:
 # Adaptador mínimo: el resto del código usa SQL estilo SQLite con ? y lastrowid.
 def __init__(self):
  # v9: pool de conexiones a Neon (antes: conexión nueva por petición = lento)
  global _PG_POOL
  self._pool=None
  try:
   if _PG_POOL is None:
    from psycopg_pool import ConnectionPool
    _PG_POOL=ConnectionPool(DATABASE_URL,min_size=1,max_size=10,kwargs={"row_factory":dict_row,"connect_timeout":15},open=True)
   self._pool=_PG_POOL; self._c=_PG_POOL.getconn()
  except Exception:
   self._pool=None; self._c=psycopg.connect(DATABASE_URL,row_factory=dict_row,connect_timeout=15)
 def execute(self,sql,params=()):
  q=sql.replace("?","%s").replace(" LIKE "," ILIKE ")
  if q.lstrip().upper().startswith("INSERT OR IGNORE"):
   q=re.sub(r"(?i)INSERT OR IGNORE","INSERT",q,count=1).rstrip().rstrip(";")+" ON CONFLICT DO NOTHING"
  m=re.match(r"(?is)\s*INSERT INTO (\w+)",q); lastrowid=None
  if m and m.group(1).lower() in _ID_TABLES and "RETURNING" not in q.upper():
   q=q.rstrip().rstrip(";")+" RETURNING id"
   cur=self._c.execute(q,params); row=cur.fetchone(); lastrowid=row["id"] if row else None
   return _Cur(cur,lastrowid)
  return _Cur(self._c.execute(q,params))
 def executescript(self,script):
  for stmt in script.split(";"):
   if stmt.strip(): self._c.execute(stmt)
 def commit(self): self._c.commit()
 def close(self):
  try: self._c.rollback()
  except Exception: pass
  if self._pool is not None: self._pool.putconn(self._c)
  else: self._c.close()
def db():
 if USE_PG: return _Pg()
 c=sqlite3.connect(DB); c.row_factory=sqlite3.Row; return c
def init():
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
 CREATE TABLE IF NOT EXISTS poker_chips(uid {big} PRIMARY KEY,chips {big} DEFAULT 5000,escrow {big} DEFAULT 0,last_refill {big} DEFAULT 0);
 CREATE INDEX IF NOT EXISTS idx_chat_room_id ON chat_msgs(room,id);
 CREATE INDEX IF NOT EXISTS idx_msgs_pair ON msgs(frm,tou,id);
 CREATE INDEX IF NOT EXISTS idx_msgs_unread ON msgs(tou,read);
 CREATE INDEX IF NOT EXISTS idx_notifs_uid ON notifs(uid,ts);
 CREATE INDEX IF NOT EXISTS idx_posts_ts ON posts(ts);
 CREATE INDEX IF NOT EXISTS idx_comments_target ON comments(kind,target);
 CREATE INDEX IF NOT EXISTS idx_photos_uid ON photos(uid,ts);
 """)
 if USE_PG:
  c.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS country TEXT DEFAULT 'ES'")
 else:
  cols=[r[1] for r in c.execute("PRAGMA table_info(users)")]
  if "country" not in cols: c.execute("ALTER TABLE users ADD COLUMN country TEXT DEFAULT 'ES'")
 c.commit(); c.close()
def pw(salt,p): return hashlib.pbkdf2_hmac('sha256',p.encode(),bytes.fromhex(salt),200000).hex()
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
def store_photo(s):
 # Devuelve lo que se guarda en DB: marcador forti-photo:<clave> si hay S3,
 # o data URI base64 si no (modo v6). Subida solo vía servidor autenticado.
 jpg=decode_photo(s)
 if USE_S3:
  key="photos/"+secrets.token_hex(16)+".jpg"; s3_put(key,jpg); return PHOTO_PREFIX+key
 return "data:image/jpeg;base64,"+base64.b64encode(jpg).decode()
def delete_stored_photo(stored):
 if USE_S3 and isinstance(stored,str) and stored.startswith(PHOTO_PREFIX):
  key=stored[len(PHOTO_PREFIX):]
  if _PHOTO_KEY_RE.match(key): s3_delete(key)
def user_row(c,r):
 if not r: return None
 d=dict(r); d.pop('salt',None); d.pop('hash',None); return d
def notify(c,uid,frm,text):
 if uid!=frm: c.execute("INSERT INTO notifs(uid,frm,text,ts) VALUES(?,?,?,?)",(uid,frm,text,int(time.time()*1000)))
def strip_known(obj,known):
 # v9: no reenviar la foto de perfil (base64 grande) de quien el cliente ya tiene en caché
 if not known: return obj
 if isinstance(obj,dict):
  uid=obj.get("uid") or obj.get("frm")
  if uid in known and isinstance(obj.get("uphoto"),str) and obj["uphoto"].startswith("data:"): obj=dict(obj); obj["uphoto"]=""
  return {k:strip_known(v,known) for k,v in obj.items()}
 if isinstance(obj,list): return [strip_known(x,known) for x in obj]
 return obj
class H(BaseHTTPRequestHandler):
 protocol_version="HTTP/1.1"  # keep-alive: no abrir conexión TCP/TLS por sondeo
 def log_message(self,*a): pass
 def send_bytes(self,b,ctype,extra=None):
  enc=""
  if len(b)>800 and "gzip" in (self.headers.get("Accept-Encoding") or ""):
   b=gzip.compress(b,6); enc="gzip"
  self.send_response(200); self.send_header("Content-Type",ctype)
  if enc: self.send_header("Content-Encoding",enc)
  for k,v in (extra or {}).items(): self.send_header(k,v)
  self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
 def public_base(self):
  host=self.headers.get("Host","forti-pablo.onrender.com")
  proto=self.headers.get("X-Forwarded-Proto","") or ("http" if host.startswith(("127.0.0.1","localhost")) else "https")
  return f"{proto}://{host}"
 def sendj(self,obj,code=200,known=None):
  obj=strip_known(resolve_photos(obj,self.public_base()),known or set())
  b=json.dumps(obj,separators=(",",":")).encode()
  if code==200:
   self.send_bytes(b,"application/json",{"Access-Control-Allow-Origin":"*","Access-Control-Allow-Headers":"Content-Type,Authorization","Access-Control-Allow-Methods":"GET,POST,OPTIONS","Cache-Control":"no-store"}); return
  self.send_response(code); self.send_header("Content-Type","application/json")
  self.send_header("Access-Control-Allow-Origin","*"); self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
 def do_OPTIONS(self): self.sendj({})
 def do_GET(self):
  p=urlparse(self.path).path
  if p in ("/","/index.html") and os.path.exists(WEB):
   b=open(WEB,'rb').read(); self.send_bytes(b,"text/html;charset=utf-8",{"Cache-Control":"no-cache"})
  elif p=="/health": self.sendj({"ok":True,"service":"forti","version":9,"chat":True,"game":True,"poker":True,"fast":True,"longpoll":True,"persistent":USE_PG,"db":"postgres" if USE_PG else "sqlite","photo_storage":"r2" if USE_S3 else "db","rooms":list(ROOMS)})
  elif p.startswith("/photo/") and USE_S3:
   key=p[len("/photo/"):]
   if not _PHOTO_KEY_RE.match(key): return self.sendj({"error":"Foto no encontrada"},404)
   try: b=s3_get(key)
   except Exception: return self.sendj({"error":"Foto no encontrada"},404)
   self.send_response(200); self.send_header("Content-Type","image/jpeg")
   self.send_header("Cache-Control","public, max-age=31536000, immutable")
   self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
  else: self.sendj({"error":"No encontrado"},404)
 def do_POST(self):
  try:
   n=int(self.headers.get("Content-Length",0))
   if n>3500000: return self.sendj({"error":"Archivo demasiado grande"},413)
   d=json.loads(self.rfile.read(n) or b"{}"); a=d.get("action","")
   c=db(); me=None; pending_deletes=[]; pending_events=[]; known=set(int(x) for x in (d.get('knownPhotos') or []) if str(x).isdigit())
   tok=(self.headers.get("Authorization","").replace("Bearer ","") or d.get("token",""))
   if tok:
    r=c.execute("SELECT uid FROM tokens WHERE t=?",(hashlib.sha256(tok.encode()).hexdigest(),)).fetchone()
    if r: me=r[0]
   def need():
    if not me: raise ValueError("Inicia sesión")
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
   def counts(kind,tid):
    return c.execute("SELECT COUNT(*) FROM likes WHERE kind=? AND target=?",(kind,tid)).fetchone()[0], c.execute("SELECT COUNT(*) FROM comments WHERE kind=? AND target=?",(kind,tid)).fetchone()[0], bool(me and c.execute("SELECT 1 FROM likes WHERE kind=? AND target=? AND uid=?",(kind,tid,me)).fetchone())
   out={}
   if a=="register":
    name=str(d.get("name","")).strip()[:80]; email=str(d.get("email","")).strip().lower()[:120]; p=str(d.get("pass",""))
    if len(name)<2 or "@" not in email or len(p)<6: raise ValueError("Revisa nombre, correo y contraseña (mínimo 6)")
    salt=secrets.token_hex(16)
    try: cur=c.execute("INSERT INTO users(name,email,salt,hash,bio,city,country,ts) VALUES(?,?,?,?,?,?,?,?)",(name,email,salt,pw(salt,p),str(d.get("bio",""))[:300],str(d.get("city",""))[:80],clean_country(d.get("country")),int(time.time()*1000)))
    except DB_INTEGRITY_ERRORS: raise ValueError("Ese correo ya tiene cuenta")
    me=cur.lastrowid; c.execute("INSERT INTO albums(uid,title,ts) VALUES(?,?,?)",(me,"Mis fotos",int(time.time()*1000)))
    t=secrets.token_urlsafe(32); c.execute("INSERT INTO tokens VALUES(?,?,?)",(hashlib.sha256(t.encode()).hexdigest(),me,int(time.time())))
    out={"token":t,"me":user_row(c,c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone())}
   elif a=="login":
    email=str(d.get("email","")).strip().lower(); r=c.execute("SELECT * FROM users WHERE email=?",(email,)).fetchone()
    if not r or not hmac.compare_digest(pw(r["salt"],str(d.get("pass",""))),r["hash"]): raise ValueError("Correo o contraseña incorrectos")
    me=r["id"]; t=secrets.token_urlsafe(32); c.execute("INSERT INTO tokens VALUES(?,?,?)",(hashlib.sha256(t.encode()).hexdigest(),me,int(time.time())))
    out={"token":t,"me":user_row(c,r)}
   elif a=="me": need(); out={"me":user_row(c,c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone())}
   elif a=="updateProfile":
    need(); photo=str(d.get("photo",""))
    cur=c.execute("SELECT photo FROM users WHERE id=?",(me,)).fetchone()[0]
    stored=store_photo(photo) if photo else cur
    c.execute("UPDATE users SET name=?,bio=?,city=?,status=?,photo=?,country=? WHERE id=?",(str(d.get("name","")).strip()[:80] or "Sin nombre",str(d.get("bio",""))[:500],str(d.get("city",""))[:80],str(d.get("status",""))[:160],stored,clean_country(d.get("country")),me))
    if photo and cur and cur!=stored: pending_deletes.append(cur)
    out={"me":user_row(c,c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone())}
   elif a=="changePass":
    need(); r=c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone()
    if not hmac.compare_digest(pw(r["salt"],str(d.get("old",""))),r["hash"]): raise ValueError("Contraseña actual incorrecta")
    if len(str(d.get("new","")))<6: raise ValueError("Mínimo 6 caracteres")
    salt=secrets.token_hex(16); c.execute("UPDATE users SET salt=?,hash=? WHERE id=?",(salt,pw(salt,str(d["new"])),me)); out={"ok":True}
   elif a in ("feed","profilePosts"):
    need(); wall=d.get("wall")
    if a=="feed": rows=c.execute("SELECT p.*,u.name uname,u.photo uphoto FROM posts p JOIN users u ON u.id=p.uid WHERE p.uid=? OR p.uid IN(SELECT b FROM follows WHERE a=?) OR p.wall=? ORDER BY p.ts DESC LIMIT 50",(me,me,me)).fetchall()
    else: rows=c.execute("SELECT p.*,u.name uname,u.photo uphoto FROM posts p JOIN users u ON u.id=p.uid WHERE p.wall=? ORDER BY p.ts DESC LIMIT 50",(wall,)).fetchall()
    out={"posts":[]}
    for r in rows:
     x=dict(r); x["likes"],x["comments"],x["liked"]=counts("post",r["id"]); out["posts"].append(x)
   elif a=="createPost":
    need(); photo=str(d.get("photo","")); text=str(d.get("text","")).strip()[:2000]
    if not text and not photo: raise ValueError("Escribe algo o añade una foto")
    wall=int(d.get("wall") or me)
    if not c.execute("SELECT 1 FROM users WHERE id=?",(wall,)).fetchone(): raise ValueError("Usuario no encontrado")
    stored=store_photo(photo) if photo else ""
    cur=c.execute("INSERT INTO posts(uid,wall,text,photo,ts) VALUES(?,?,?,?,?)",(me,wall,text,stored,int(time.time()*1000)))
    notify(c,wall,me,"ha escrito en tu tablón"); out={"id":cur.lastrowid}
   elif a=="deletePost":
    need(); r=c.execute("SELECT photo FROM posts WHERE id=? AND uid=?",(d.get("id"),me)).fetchone()
    cur=c.execute("DELETE FROM posts WHERE id=? AND uid=?",(d.get("id"),me))
    if r and cur.rowcount: pending_deletes.append(r[0])
    out={"ok":True}
   elif a=="like":
    need(); kind=d.get("kind"); tid=int(d.get("target"))
    if kind not in ("post","photo"): raise ValueError("Tipo no válido")
    if c.execute("SELECT 1 FROM likes WHERE kind=? AND target=? AND uid=?",(kind,tid,me)).fetchone(): c.execute("DELETE FROM likes WHERE kind=? AND target=? AND uid=?",(kind,tid,me))
    else:
     c.execute("INSERT INTO likes VALUES(?,?,?)",(kind,tid,me))
     tbl="posts" if kind=="post" else "photos"; r=c.execute(f"SELECT uid FROM {tbl} WHERE id=?",(tid,)).fetchone()
     if r: notify(c,r[0],me,"le ha gustado tu "+("publicación" if kind=="post" else "foto"))
    out={"ok":True}
   elif a=="comments":
    need(); rows=c.execute("SELECT cm.*,u.name uname,u.photo uphoto FROM comments cm JOIN users u ON u.id=cm.uid WHERE kind=? AND target=? ORDER BY ts",(d.get("kind"),d.get("target"))).fetchall()
    out={"comments":[dict(r) for r in rows]}
   elif a=="addComment":
    need(); kind=d.get("kind"); tid=int(d.get("target")); text=str(d.get("text","")).strip()[:1000]
    if kind not in ("post","photo") or not text: raise ValueError("Escribe un comentario")
    c.execute("INSERT INTO comments(kind,target,uid,text,ts) VALUES(?,?,?,?,?)",(kind,tid,me,text,int(time.time()*1000)))
    tbl="posts" if kind=="post" else "photos"; r=c.execute(f"SELECT uid FROM {tbl} WHERE id=?",(tid,)).fetchone()
    if r: notify(c,r[0],me,"ha comentado tu "+("publicación" if kind=="post" else "foto"))
    out={"ok":True}
   elif a=="people":
    need(); q="%"+str(d.get("q",""))+"%"; rows=c.execute("SELECT id,name,bio,city,country,status,photo FROM users WHERE name LIKE ? OR city LIKE ? OR country LIKE ? ORDER BY name LIMIT 100",(q,q,q)).fetchall()
    out={"people":[]}
    for r in rows:
     x=dict(r); x["following"]=bool(c.execute("SELECT 1 FROM follows WHERE a=? AND b=?",(me,r["id"])).fetchone()); out["people"].append(x)
   elif a=="profile":
    need(); uid=int(d.get("uid") or me); r=c.execute("SELECT id,name,bio,city,country,status,photo,ts FROM users WHERE id=?",(uid,)).fetchone()
    if not r: raise ValueError("Usuario no encontrado")
    out={"user":dict(r),"followers":c.execute("SELECT COUNT(*) FROM follows WHERE b=?",(uid,)).fetchone()[0],"followingCount":c.execute("SELECT COUNT(*) FROM follows WHERE a=?",(uid,)).fetchone()[0],
     "following":bool(c.execute("SELECT 1 FROM follows WHERE a=? AND b=?",(me,uid)).fetchone()),
     "friends":[dict(x) for x in c.execute("SELECT u.id,u.name,u.photo FROM follows f JOIN users u ON u.id=f.b WHERE f.a=? LIMIT 30",(uid,)).fetchall()],
     "photos":[dict(x) for x in c.execute("SELECT * FROM photos WHERE uid=? ORDER BY ts DESC LIMIT 30",(uid,)).fetchall()]}
   elif a=="follow":
    need(); uid=int(d["uid"])
    if uid==me: raise ValueError("No puedes seguirte a ti mismo")
    if c.execute("SELECT 1 FROM follows WHERE a=? AND b=?",(me,uid)).fetchone(): c.execute("DELETE FROM follows WHERE a=? AND b=?",(me,uid))
    else: c.execute("INSERT INTO follows VALUES(?,?)",(me,uid)); notify(c,uid,me,"te ha añadido como amigo")
    out={"ok":True}
   elif a=="albums":
    need(); uid=int(d.get("uid") or me); rows=c.execute("SELECT a.*,(SELECT COUNT(*) FROM photos p WHERE p.album=a.id) n,(SELECT photo FROM photos p WHERE p.album=a.id ORDER BY ts DESC LIMIT 1) cover FROM albums a WHERE uid=? ORDER BY ts DESC",(uid,)).fetchall()
    out={"albums":[dict(r) for r in rows]}
   elif a=="createAlbum":
    need(); title=str(d.get("title","")).strip()[:80]
    if not title: raise ValueError("Pon un nombre al álbum")
    cur=c.execute("INSERT INTO albums(uid,title,ts) VALUES(?,?,?)",(me,title,int(time.time()*1000))); out={"id":cur.lastrowid}
   elif a=="addPhoto":
    need(); photo=str(d.get("photo",""))
    if not photo: raise ValueError("Foto no válida o demasiado grande")
    stored=store_photo(photo)
    album=int(d.get("album") or 0)
    if not c.execute("SELECT 1 FROM albums WHERE id=? AND uid=?",(album,me)).fetchone():
     cur=c.execute("INSERT INTO albums(uid,title,ts) VALUES(?,?,?)",(me,"Mis fotos",int(time.time()*1000))); album=cur.lastrowid
    cur=c.execute("INSERT INTO photos(uid,album,caption,photo,ts) VALUES(?,?,?,?,?)",(me,album,str(d.get("caption",""))[:500],stored,int(time.time()*1000))); out={"id":cur.lastrowid}
   elif a=="photos":
    need(); album=d.get("album"); uid=d.get("uid")
    if album: rows=c.execute("SELECT p.*,u.name uname FROM photos p JOIN users u ON u.id=p.uid WHERE album=? ORDER BY ts DESC",(album,)).fetchall()
    else: rows=c.execute("SELECT p.*,u.name uname FROM photos p JOIN users u ON u.id=p.uid WHERE p.uid=? ORDER BY ts DESC",(uid or me,)).fetchall()
    out={"photos":[]}
    for r in rows:
     x=dict(r); x["likes"],x["comments"],x["liked"]=counts("photo",r["id"]); out["photos"].append(x)
   elif a=="deletePhoto":
    need(); r=c.execute("SELECT photo FROM photos WHERE id=? AND uid=?",(d.get("id"),me)).fetchone()
    cur=c.execute("DELETE FROM photos WHERE id=? AND uid=?",(d.get("id"),me))
    if r and cur.rowcount: pending_deletes.append(r[0])
    out={"ok":True}
   elif a=="conversations":
    need(); rows=c.execute("SELECT id,name,photo,country FROM users WHERE id<>? ORDER BY name",(me,)).fetchall(); out={"people":[]}
    for r in rows:
     last=c.execute("SELECT text,ts FROM msgs WHERE (frm=? AND tou=?) OR (frm=? AND tou=?) ORDER BY ts DESC LIMIT 1",(me,r["id"],r["id"],me)).fetchone()
     unread=c.execute("SELECT COUNT(*) FROM msgs WHERE frm=? AND tou=? AND read=0",(r["id"],me)).fetchone()[0]
     x=dict(r); x["last"]=last[0] if last else ""; x["ts"]=last[1] if last else 0; x["unread"]=unread; out["people"].append(x)
    out["people"].sort(key=lambda x:-x["ts"])
   elif a=="messages":
    need(); uid=int(d["uid"]); since=int(d.get("since") or 0)
    if since>0:
     rows=c.execute("SELECT * FROM msgs WHERE id>? AND ((frm=? AND tou=?) OR (frm=? AND tou=?)) ORDER BY id LIMIT 100",(since,me,uid,uid,me)).fetchall()
    else:
     rows=list(reversed(c.execute("SELECT * FROM msgs WHERE (frm=? AND tou=?) OR (frm=? AND tou=?) ORDER BY id DESC LIMIT 100",(me,uid,uid,me)).fetchall()))
    c.execute("UPDATE msgs SET read=1 WHERE frm=? AND tou=? AND read=0",(uid,me))
    peer_read=c.execute("SELECT MAX(id) FROM msgs WHERE frm=? AND tou=? AND read=1",(me,uid)).fetchone()[0] or 0
    # si el otro leyó, despertarle los ticks en su próximo sondeo corto (cliente repite wait)
    out={"messages":[dict(r) for r in rows],"peerRead":peer_read}
   elif a=="sendMsg":
    need(); uid=int(d["uid"]); text=str(d.get("text","")).strip()[:2000]
    if not text: raise ValueError("Escribe un mensaje")
    ts=int(time.time()*1000); cur=c.execute("INSERT INTO msgs(frm,tou,text,ts) VALUES(?,?,?,?)",(me,uid,text,ts)); notify(c,uid,me,"te ha enviado un mensaje privado")
    pending_events.append(dm_key(me,uid)); out={"ok":True,"id":cur.lastrowid,"ts":ts}
   elif a=="notifications":
    need()
    if d.get("light"):
     out={"unread":c.execute("SELECT COUNT(*) FROM notifs WHERE uid=? AND read=0",(me,)).fetchone()[0],
          "unreadMsgs":c.execute("SELECT COUNT(*) FROM msgs WHERE tou=? AND read=0",(me,)).fetchone()[0]}
    else:
     rows=c.execute("SELECT n.*,u.name uname,u.photo uphoto FROM notifs n JOIN users u ON u.id=n.frm WHERE n.uid=? ORDER BY ts DESC LIMIT 50",(me,)).fetchall()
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
     cur=c.execute("DELETE FROM chat_msgs WHERE id=? AND uid=?",(int(d["id"]),me))
     if not cur.rowcount: raise ValueError("Solo puedes borrar tus mensajes")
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
      text=str(d.get("text","")).strip()
      if not text: raise ValueError("Escribe un mensaje")
      if len(text)>500: raise ValueError("Mensaje demasiado largo (máximo 500 caracteres)")
      recent=c.execute("SELECT COUNT(*) FROM chat_msgs WHERE uid=? AND ts>?",(me,now-10000)).fetchone()[0]
      if recent>=5: raise ValueError("Vas muy rápido. Espera unos segundos (anti-spam)")
      cur=c.execute("INSERT INTO chat_msgs(room,uid,text,ts) VALUES(?,?,?,?)",(room,me,text,now))
      pending_events.append(f"chat:{room}"); out={"ok":True,"id":cur.lastrowid,"ts":now}
     else:
      since=int(d.get("since") or 0)
      rows=c.execute("SELECT m.*,u.name uname,u.photo uphoto,u.country ucountry FROM chat_msgs m JOIN users u ON u.id=m.uid WHERE m.room=? AND m.id>? AND m.uid NOT IN(SELECT b FROM blocks WHERE a=?) ORDER BY m.id DESC LIMIT 100",(room,since,me)).fetchall()
      msgs=[dict(r) for r in reversed(rows)]
      for m in msgs: m["countryName"]=COUNTRIES.get(m.get("ucountry") or "OT","Otro país")
      blocked_ids=set(r[0] for r in c.execute("SELECT b FROM blocks WHERE a=?",(me,)).fetchall())
      all_online=[u for u in presence_online(now) if u["id"] not in blocked_ids]
      online=[u for u in all_online if u.get("room")==room]
      for u in online:
       u["countryName"]=COUNTRIES.get(u.get("country") or "OT","Otro país"); u.pop("infoTs",None); u.pop("ts",None)
       if u["id"] in known and str(u.get("photo","")).startswith("data:"): u["photo"]=""
      counts={}
      for u in all_online: counts[u.get("room")]=counts.get(u.get("room"),0)+1
      out={"room":room,"roomName":ROOMS[room],"messages":msgs,"online":online,"onlineCount":len(online),"roomCounts":counts}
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
   elif a in ("pokerBalance","pokerRefill","pokerCreate","pokerQuick","pokerJoin","pokerList","pokerState","pokerStart","pokerAct","pokerEmote","pokerLeave"):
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
      elif a=="pokerEmote":
       text=str(d.get("text","")).strip()
       if text not in POKER_EMOTES: raise ValueError("Emote no válido")
       if t["emotes"] and t["emotes"][-1]["uid"]==me and now-t["emotes"][-1]["ts"]<2: raise ValueError("Espera un poco")
       t["emotes"].append({"uid":me,"name":t["players"][me]["name"],"text":text,"ts":now}); t["emotes"]=t["emotes"][-30:]
       out={"poker":poker_state(c,t,me,d.get("knownPhotos"))}
      else: # pokerState
       out={"poker":poker_state(c,t,me,d.get("knownPhotos"))}
   else: raise ValueError("Acción no válida")
   c.commit(); c.close()
   for _k in pending_events: bump_event(_k)
   for _st in pending_deletes: delete_stored_photo(_st)
   self.sendj(out,known=known)
  except Exception as e:
   try: c.close()
   except Exception: pass
   self.sendj({"error":str(e)},400)
if __name__=="__main__":
 init(); port=int(os.environ.get("PORT","8765")); print("Forti en",port,flush=True)
 srv=ThreadingHTTPServer(("0.0.0.0",port),H); srv.daemon_threads=True; srv.serve_forever()
