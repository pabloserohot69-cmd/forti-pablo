# Monstruito v22 — Neon forzando IPv4

APK: `monstruito-android-v20.apk` (Monstruito 20.0, versionCode 20; cliente
sin cambios de comportamiento, solo versión).
Servidor: 7 archivos (`server.py`, `index.html`, `Dockerfile`, `render.yaml`,
`requirements.txt`, `README.md`, `monstruito.webp`). `/health` version 22,
`dbIpv4:true`, `bootFix:true`, `dbReady`, `dbState`.

## Qué falló en v21
En Render, la conexión a Neon intentaba la dirección IPv6 del pooler,
inalcanzable desde Render: `dbReady:false`/`waking` durante minutos.
En v19 conectaba a ratos según la dirección que eligiera libpq.

## Arreglo v22 (sin tocar Environment)
- Se parsea `DATABASE_URL` en memoria (nunca se registra URL, credenciales,
  hostname completo ni IPs; logger del pool silenciado y errores saneados
  a solo el tipo de excepción).
- El hostname se resuelve SOLO a registros A (IPv4, caché 5 min, se
  invalida al recrear el pool). Se conecta con `hostaddr=<IPv4>` y
  `host=<hostname>`: libpq marca a la IPv4 pero usa el hostname para
  SNI/TLS, que es como Neon enruta. Varios A: pares repetidos, libpq
  prueba el siguiente. Sin registro A: DNS normal (y se descarta un
  `hostaddr` IPv6 heredado de la URL).
- Neon: `sslmode=require` forzado si falta o es más débil (se respeta
  `verify-ca`/`verify-full`), `sslsni=1`, `channel_binding` tal cual
  venga en la URL. `options=endpoint=...` se respeta si ya viene; con
  libpq moderno el SNI basta y no se añade.
- Pooler (`-pooler` o `pgbouncer=true`): `prepare_threshold=None`
  (PgBouncer transaction mode) y se retira `pgbouncer`/parámetros de ORM
  que libpq rechaza. Pool local pequeño (5) como en v21.
- Se mantiene v21 (puerto primero, supervisor, 503 español), v20
  (aviso no bloqueante, directos) y v19 (media por URL).

## Despliegue
1. Subir los 7 archivos a la raíz del repo `forti-pablo`.
2. Render Manual Deploy conservando Environment (`DATABASE_URL` Neon).
3. Verificar `/health`: `version:22, dbIpv4:true, bootFix:true,
   persistent:true, db:"postgres"` y `dbReady:true` en segundos.
4. Pablo instala la APK encima.
