#!/usr/bin/env python3
# Forti backend seguro: solo stdlib, SQLite parametrizado, PBKDF2, tokens aleatorios.
import os, json, sqlite3, hashlib, hmac, secrets, base64, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse
DB=os.environ.get("FORTI_DB","/tmp/forti.db")
COUNTRIES={"ES":"España","MX":"México","AR":"Argentina","CO":"Colombia","CL":"Chile","PE":"Perú","VE":"Venezuela","EC":"Ecuador","BO":"Bolivia","PY":"Paraguay","UY":"Uruguay","GT":"Guatemala","CU":"Cuba","DO":"República Dominicana","HN":"Honduras","NI":"Nicaragua","SV":"El Salvador","CR":"Costa Rica","PA":"Panamá","PR":"Puerto Rico","US":"Estados Unidos","BR":"Brasil","OT":"Otro país"}
ROOMS={"internacional":"🌍 Internacional","espana":"🇪🇸 España","mexico":"🇲🇽 México","argentina":"🇦🇷 Argentina","colombia":"🇨🇴 Colombia","chile":"🇨🇱 Chile","peru":"🇵🇪 Perú","venezuela":"🇻🇪 Venezuela","ecuador":"🇪🇨 Ecuador","bolivia":"🇧🇴 Bolivia","paraguay":"🇵🇾 Paraguay","uruguay":"🇺🇾 Uruguay","guatemala":"🇬🇹 Guatemala","cuba":"🇨🇺 Cuba","dominicana":"🇩🇴 República Dominicana","honduras":"🇭🇳 Honduras","nicaragua":"🇳🇮 Nicaragua","salvador":"🇸🇻 El Salvador","costarica":"🇨🇷 Costa Rica","panama":"🇵🇦 Panamá","puertorico":"🇵🇷 Puerto Rico","usa":"🇺🇸 Estados Unidos","brasil":"🇧🇷 Brasil","resto":"🌐 Resto del mundo"}
def clean_country(v):
 v=str(v or "ES").strip().upper()[:2]
 return v if v in COUNTRIES else "OT"
def clean_room(v):
 v=str(v or "internacional").strip().lower()[:30]
 if v not in ROOMS: raise ValueError("Sala no válida")
 return v
WEB=os.path.join(os.path.dirname(__file__),"index.html")
def db():
 c=sqlite3.connect(DB); c.row_factory=sqlite3.Row; return c
def init():
 c=db(); c.executescript("""
 CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY,name TEXT,email TEXT UNIQUE,salt TEXT,hash TEXT,bio TEXT DEFAULT '',city TEXT DEFAULT '',status TEXT DEFAULT '',photo TEXT DEFAULT '',ts INTEGER);
 CREATE TABLE IF NOT EXISTS tokens(t TEXT PRIMARY KEY,uid INTEGER,ts INTEGER);
 CREATE TABLE IF NOT EXISTS posts(id INTEGER PRIMARY KEY,uid INTEGER,wall INTEGER,text TEXT,photo TEXT DEFAULT '',ts INTEGER);
 CREATE TABLE IF NOT EXISTS albums(id INTEGER PRIMARY KEY,uid INTEGER,title TEXT,ts INTEGER);
 CREATE TABLE IF NOT EXISTS photos(id INTEGER PRIMARY KEY,uid INTEGER,album INTEGER,caption TEXT,photo TEXT,ts INTEGER);
 CREATE TABLE IF NOT EXISTS comments(id INTEGER PRIMARY KEY,kind TEXT,target INTEGER,uid INTEGER,text TEXT,ts INTEGER);
 CREATE TABLE IF NOT EXISTS likes(kind TEXT,target INTEGER,uid INTEGER,PRIMARY KEY(kind,target,uid));
 CREATE TABLE IF NOT EXISTS follows(a INTEGER,b INTEGER,PRIMARY KEY(a,b));
 CREATE TABLE IF NOT EXISTS msgs(id INTEGER PRIMARY KEY,frm INTEGER,tou INTEGER,text TEXT,ts INTEGER,read INTEGER DEFAULT 0);
 CREATE TABLE IF NOT EXISTS notifs(id INTEGER PRIMARY KEY,uid INTEGER,frm INTEGER,text TEXT,ts INTEGER,read INTEGER DEFAULT 0);
 CREATE TABLE IF NOT EXISTS chat_msgs(id INTEGER PRIMARY KEY,room TEXT,uid INTEGER,text TEXT,ts INTEGER);
 CREATE TABLE IF NOT EXISTS chat_presence(uid INTEGER PRIMARY KEY,room TEXT,ts INTEGER);
 CREATE TABLE IF NOT EXISTS chat_reports(id INTEGER PRIMARY KEY,msg INTEGER,reporter INTEGER,reason TEXT,ts INTEGER,UNIQUE(msg,reporter));
 CREATE TABLE IF NOT EXISTS blocks(a INTEGER,b INTEGER,PRIMARY KEY(a,b));
 """)
 cols=[r[1] for r in c.execute("PRAGMA table_info(users)")]
 if "country" not in cols: c.execute("ALTER TABLE users ADD COLUMN country TEXT DEFAULT 'ES'")
 c.commit(); c.close()
def pw(salt,p): return hashlib.pbkdf2_hmac('sha256',p.encode(),bytes.fromhex(salt),200000).hex()
def valid_photo(s):
 if not s: return True
 if len(s)>2800000: return False
 for p,m in [("data:image/jpeg;base64,",b"\xff\xd8"),("data:image/png;base64,",b"\x89PNG"),("data:image/webp;base64,",b"RIFF")]:
  if s.startswith(p):
   try: return base64.b64decode(s[len(p):],validate=True)[:4].startswith(m[:2])
   except Exception: return False
 return False
def user_row(c,r):
 if not r: return None
 d=dict(r); d.pop('salt',None); d.pop('hash',None); return d
def notify(c,uid,frm,text):
 if uid!=frm: c.execute("INSERT INTO notifs(uid,frm,text,ts) VALUES(?,?,?,?)",(uid,frm,text,int(time.time()*1000)))
class H(BaseHTTPRequestHandler):
 def log_message(self,*a): pass
 def sendj(self,obj,code=200):
  b=json.dumps(obj).encode(); self.send_response(code)
  self.send_header("Content-Type","application/json"); self.send_header("Access-Control-Allow-Origin","*")
  self.send_header("Access-Control-Allow-Headers","Content-Type,Authorization"); self.send_header("Access-Control-Allow-Methods","GET,POST,OPTIONS")
  self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
 def do_OPTIONS(self): self.sendj({})
 def do_GET(self):
  p=urlparse(self.path).path
  if p in ("/","/index.html") and os.path.exists(WEB):
   b=open(WEB,'rb').read(); self.send_response(200); self.send_header("Content-Type","text/html;charset=utf-8"); self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
  elif p=="/health": self.sendj({"ok":True,"service":"forti","version":3,"chat":True,"rooms":list(ROOMS)})
  else: self.sendj({"error":"No encontrado"},404)
 def do_POST(self):
  try:
   n=int(self.headers.get("Content-Length",0))
   if n>3500000: return self.sendj({"error":"Archivo demasiado grande"},413)
   d=json.loads(self.rfile.read(n) or b"{}"); a=d.get("action","")
   c=db(); me=None
   tok=(self.headers.get("Authorization","").replace("Bearer ","") or d.get("token",""))
   if tok:
    r=c.execute("SELECT uid FROM tokens WHERE t=?",(hashlib.sha256(tok.encode()).hexdigest(),)).fetchone()
    if r: me=r[0]
   def need():
    if not me: raise ValueError("Inicia sesión")
   def counts(kind,tid):
    return c.execute("SELECT COUNT(*) FROM likes WHERE kind=? AND target=?",(kind,tid)).fetchone()[0], c.execute("SELECT COUNT(*) FROM comments WHERE kind=? AND target=?",(kind,tid)).fetchone()[0], bool(me and c.execute("SELECT 1 FROM likes WHERE kind=? AND target=? AND uid=?",(kind,tid,me)).fetchone())
   out={}
   if a=="register":
    name=str(d.get("name","")).strip()[:80]; email=str(d.get("email","")).strip().lower()[:120]; p=str(d.get("pass",""))
    if len(name)<2 or "@" not in email or len(p)<6: raise ValueError("Revisa nombre, correo y contraseña (mínimo 6)")
    salt=secrets.token_hex(16)
    try: cur=c.execute("INSERT INTO users(name,email,salt,hash,bio,city,country,ts) VALUES(?,?,?,?,?,?,?,?)",(name,email,salt,pw(salt,p),str(d.get("bio",""))[:300],str(d.get("city",""))[:80],clean_country(d.get("country")),int(time.time()*1000)))
    except sqlite3.IntegrityError: raise ValueError("Ese correo ya tiene cuenta")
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
    if photo and not valid_photo(photo): raise ValueError("Foto no válida o demasiado grande")
    cur=c.execute("SELECT photo FROM users WHERE id=?",(me,)).fetchone()[0]
    c.execute("UPDATE users SET name=?,bio=?,city=?,status=?,photo=?,country=? WHERE id=?",(str(d.get("name","")).strip()[:80] or "Sin nombre",str(d.get("bio",""))[:500],str(d.get("city",""))[:80],str(d.get("status",""))[:160],photo or cur,clean_country(d.get("country")),me))
    out={"me":user_row(c,c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone())}
   elif a=="changePass":
    need(); r=c.execute("SELECT * FROM users WHERE id=?",(me,)).fetchone()
    if not hmac.compare_digest(pw(r["salt"],str(d.get("old",""))),r["hash"]): raise ValueError("Contraseña actual incorrecta")
    if len(str(d.get("new","")))<6: raise ValueError("Mínimo 6 caracteres")
    salt=secrets.token_hex(16); c.execute("UPDATE users SET salt=?,hash=? WHERE id=?",(salt,pw(salt,str(d["new"])),me)); out={"ok":True}
   elif a in ("feed","profilePosts"):
    need(); wall=d.get("wall")
    if a=="feed": rows=c.execute("SELECT p.*,u.name uname,u.photo uphoto FROM posts p JOIN users u ON u.id=p.uid WHERE p.uid=? OR p.uid IN(SELECT b FROM follows WHERE a=?) OR p.wall=? ORDER BY p.ts DESC LIMIT 100",(me,me,me)).fetchall()
    else: rows=c.execute("SELECT p.*,u.name uname,u.photo uphoto FROM posts p JOIN users u ON u.id=p.uid WHERE p.wall=? ORDER BY p.ts DESC LIMIT 100",(wall,)).fetchall()
    out={"posts":[]}
    for r in rows:
     x=dict(r); x["likes"],x["comments"],x["liked"]=counts("post",r["id"]); out["posts"].append(x)
   elif a=="createPost":
    need(); photo=str(d.get("photo","")); text=str(d.get("text","")).strip()[:2000]
    if not text and not photo: raise ValueError("Escribe algo o añade una foto")
    if not valid_photo(photo): raise ValueError("Foto no válida")
    wall=int(d.get("wall") or me); cur=c.execute("INSERT INTO posts(uid,wall,text,photo,ts) VALUES(?,?,?,?,?)",(me,wall,text,photo,int(time.time()*1000)))
    notify(c,wall,me,"ha escrito en tu tablón"); out={"id":cur.lastrowid}
   elif a=="deletePost":
    need(); c.execute("DELETE FROM posts WHERE id=? AND uid=?",(d.get("id"),me)); out={"ok":True}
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
    if not valid_photo(photo) or not photo: raise ValueError("Foto no válida o demasiado grande")
    album=int(d.get("album") or 0)
    if not c.execute("SELECT 1 FROM albums WHERE id=? AND uid=?",(album,me)).fetchone():
     cur=c.execute("INSERT INTO albums(uid,title,ts) VALUES(?,?,?)",(me,"Mis fotos",int(time.time()*1000))); album=cur.lastrowid
    cur=c.execute("INSERT INTO photos(uid,album,caption,photo,ts) VALUES(?,?,?,?,?)",(me,album,str(d.get("caption",""))[:500],photo,int(time.time()*1000))); out={"id":cur.lastrowid}
   elif a=="photos":
    need(); album=d.get("album"); uid=d.get("uid")
    if album: rows=c.execute("SELECT p.*,u.name uname FROM photos p JOIN users u ON u.id=p.uid WHERE album=? ORDER BY ts DESC",(album,)).fetchall()
    else: rows=c.execute("SELECT p.*,u.name uname FROM photos p JOIN users u ON u.id=p.uid WHERE p.uid=? ORDER BY ts DESC",(uid or me,)).fetchall()
    out={"photos":[]}
    for r in rows:
     x=dict(r); x["likes"],x["comments"],x["liked"]=counts("photo",r["id"]); out["photos"].append(x)
   elif a=="deletePhoto":
    need(); c.execute("DELETE FROM photos WHERE id=? AND uid=?",(d.get("id"),me)); out={"ok":True}
   elif a=="conversations":
    need(); rows=c.execute("SELECT id,name,photo,country FROM users WHERE id<>? ORDER BY name",(me,)).fetchall(); out={"people":[]}
    for r in rows:
     last=c.execute("SELECT text,ts FROM msgs WHERE (frm=? AND tou=?) OR (frm=? AND tou=?) ORDER BY ts DESC LIMIT 1",(me,r["id"],r["id"],me)).fetchone()
     unread=c.execute("SELECT COUNT(*) FROM msgs WHERE frm=? AND tou=? AND read=0",(r["id"],me)).fetchone()[0]
     x=dict(r); x["last"]=last[0] if last else ""; x["ts"]=last[1] if last else 0; x["unread"]=unread; out["people"].append(x)
    out["people"].sort(key=lambda x:-x["ts"])
   elif a=="messages":
    need(); uid=int(d["uid"]); rows=c.execute("SELECT * FROM msgs WHERE (frm=? AND tou=?) OR (frm=? AND tou=?) ORDER BY ts",(me,uid,uid,me)).fetchall()
    c.execute("UPDATE msgs SET read=1 WHERE frm=? AND tou=?",(uid,me)); out={"messages":[dict(r) for r in rows]}
   elif a=="sendMsg":
    need(); uid=int(d["uid"]); text=str(d.get("text","")).strip()[:2000]
    if not text: raise ValueError("Escribe un mensaje")
    c.execute("INSERT INTO msgs(frm,tou,text,ts) VALUES(?,?,?,?)",(me,uid,text,int(time.time()*1000))); notify(c,uid,me,"te ha enviado un mensaje privado"); out={"ok":True}
   elif a=="notifications":
    need(); rows=c.execute("SELECT n.*,u.name uname,u.photo uphoto FROM notifs n JOIN users u ON u.id=n.frm WHERE n.uid=? ORDER BY ts DESC LIMIT 100",(me,)).fetchall()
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
     c.execute("INSERT INTO chat_presence VALUES(?,?,?) ON CONFLICT(uid) DO UPDATE SET room=excluded.room,ts=excluded.ts",(me,room,now))
     if a=="chatSend":
      text=str(d.get("text","")).strip()
      if not text: raise ValueError("Escribe un mensaje")
      if len(text)>500: raise ValueError("Mensaje demasiado largo (máximo 500 caracteres)")
      recent=c.execute("SELECT COUNT(*) FROM chat_msgs WHERE uid=? AND ts>?",(me,now-10000)).fetchone()[0]
      if recent>=5: raise ValueError("Vas muy rápido. Espera unos segundos (anti-spam)")
      cur=c.execute("INSERT INTO chat_msgs(room,uid,text,ts) VALUES(?,?,?,?)",(room,me,text,now)); out={"ok":True,"id":cur.lastrowid}
     else:
      since=int(d.get("since") or 0)
      rows=c.execute("SELECT m.*,u.name uname,u.photo uphoto,u.country ucountry FROM chat_msgs m JOIN users u ON u.id=m.uid WHERE m.room=? AND m.id>? AND m.uid NOT IN(SELECT b FROM blocks WHERE a=?) ORDER BY m.id DESC LIMIT 100",(room,since,me)).fetchall()
      msgs=[dict(r) for r in reversed(rows)]
      for m in msgs: m["countryName"]=COUNTRIES.get(m.get("ucountry") or "OT","Otro país")
      online=[dict(r) for r in c.execute("SELECT u.id,u.name,u.photo,u.country,p.room FROM chat_presence p JOIN users u ON u.id=p.uid WHERE p.ts>? AND u.id NOT IN(SELECT b FROM blocks WHERE a=?) ORDER BY u.name",(now-45000,me)).fetchall()]
      for u in online: u["countryName"]=COUNTRIES.get(u.get("country") or "OT","Otro país")
      counts={r[0]:r[1] for r in c.execute("SELECT room,COUNT(*) FROM chat_presence WHERE ts>? GROUP BY room",(now-45000,)).fetchall()}
      out={"room":room,"roomName":ROOMS[room],"messages":msgs,"online":online,"onlineCount":len(online),"roomCounts":counts,
           "blocked":[dict(r) for r in c.execute("SELECT u.id,u.name,u.photo,u.country FROM blocks b JOIN users u ON u.id=b.b WHERE b.a=?",(me,)).fetchall()]}
   else: raise ValueError("Acción no válida")
   c.commit(); c.close(); self.sendj(out)
  except Exception as e:
   try: c.close()
   except Exception: pass
   self.sendj({"error":str(e)},400)
if __name__=="__main__":
 init(); port=int(os.environ.get("PORT","8765")); print("Forti en",port,flush=True)
 ThreadingHTTPServer(("0.0.0.0",port),H).serve_forever()
