# Monstruito v21 — arranque que nunca bloquea el puerto

APK: `monstruito-android-v19.apk` (Monstruito 19.0, versionCode 19).
Servidor: 7 archivos (`server.py`, `index.html`, `Dockerfile`, `render.yaml`,
`requirements.txt`, `README.md`, `monstruito.webp`). `/health` version 21,
`bootFix:true`, `dbReady`, `dbState` (`ready`/`waking`), `degraded`.

## Qué falló en v20
`init()` (Neon) corría ANTES de abrir el puerto HTTP. Si Neon tardaba en
despertar, Render no detectaba puerto y el despliegue moría (2 veces);
v19 siguió en vivo. Además `reconnect_timeout` corto (20 s) hacía que el
pool dejara de reintentar y quedara muerto aunque Neon volviera.

## Arreglo v21
- El puerto HTTP abre primero; `/health` responde enseguida degradado
  (`ok:true, dbReady:false, dbState:"waking"`) mientras Neon despierta.
- Hilo supervisor: `init()`/migraciones en segundo plano con backoff
  1→2→4→8→10 s, sin límite de intentos; al conectar marca `dbReady:true`
  y arranca push/migración de media una sola vez.
- Peticiones con DB despertando: esperan acotado 8 s y, si sigue, 503 en
  español `dbWaking:true, retry:true` SIN haber ejecutado nada (el cliente
  reintenta entero, también escrituras, sin duplicar).
- Pool Neon: `min_size=0`, `open(wait=False)` (crear el pool no bloquea),
  `max_size=5`, `connect_timeout=5`, `getconn` 5 s, `statement_timeout`
  15 s, `max_idle=60`, `max_lifetime=300`, `reconnect_timeout=3600`.
  La URL se usa tal cual (pooler si así está en Render Environment; nunca
  en el repo). Sin fallback directo que duplique esperas ni salte el pooler.
- Tras cada fallo de init se recrea el pool; si una petición detecta la DB
  caída, el supervisor re-comprueba (vía rápida de esquema: 1 consulta si
  `schema_version>=21`, en vez de ~100 DDL por arranque).
- Se mantiene v20 (aviso no bloqueante, directos) y v19 (media por URL).

## Despliegue
1. Subir los 7 archivos a la raíz del repo `forti-pablo`.
2. Render Manual Deploy conservando Environment (`DATABASE_URL` Neon).
3. Verificar `/health`: `version:21, bootFix:true, persistent:true,
   db:"postgres"` y `dbReady:true` (puede tardar unos segundos en pasar
   de `waking` a `ready`; el despliegue ya no depende de ello).
4. Pablo instala la APK encima.
