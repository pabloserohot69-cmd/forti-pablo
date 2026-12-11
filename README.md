# Monstruito v24 — inicio de sesión visible

Acceso primero en móvil: pestañas Iniciar sesión/Crear cuenta, recuperar en la misma pantalla, sin token se pinta al instante y sesión caducada devuelve 401 `authRequired` limpiando la sesión local. Health version 24, `authFirst:true`. APK `monstruito-android-v22.apk` (22.0/versionCode 22).

## Heredado v23 — pooler Neon sin startup parameters

Servidor: 7 archivos (`server.py`, `index.html`, `Dockerfile`, `render.yaml`,
`requirements.txt`, `README.md`, `monstruito.webp`). `/health` version 24,
`poolerFix:true`, `dbIpv4:true`, `bootFix:true`, `dbReady`, `dbState`.

## Qué falló en v22
El pooler de Neon (PgBouncer) rechazaba el startup parameter
`options=-c statement_timeout=15000` (`unsupported-startup-parameter`):
la conexión nunca abría y `dbReady` quedaba `false`.

## Arreglo v23 (sin tocar Environment)
- Lista blanca de parámetros de conexión libpq seguros (`sslmode`,
  `sslsni`, `channel_binding`, certificados, `target_session_attrs`,
  `load_balance_mode`, `gssencmode`). Fuera `options` (incluido
  `endpoint=`, innecesario: Neon enruta por SNI), `application_name`,
  `search_path`, `statement_timeout` y cualquier clave desconocida/ORM
  que venga en la URL. Nunca se registra URL, credenciales ni host.
- Timeouts dentro de la transacción, compatibles con PgBouncer en modo
  transaction: antes de la primera sentencia de cada transacción,
  `SET LOCAL statement_timeout=15000` y `SET LOCAL lock_timeout=10000`.
  Se limpian solos al commit/rollback, sin filtrarse a otra conexión.
- Se mantiene: IPv4 forzada (v22), puerto primero/bootFix (v21), aviso
  de conexión no bloqueante y directos (v20), media por URL (v19).

## Pruebas VM
- Parámetros: URL pooler con `options`/`application_name`/`search_path`/
  `pgbouncer` -> kwargs sin ninguno, `prepare_threshold=None`, IPv4 y
  `channel_binding` intactos. PASS.
- Postgres local real con `options` en la URL: health v24 `dbReady:true`,
  registro/feed/liveList 200, `SHOW statement_timeout` = 15 s dentro de
  la transacción y reaplicado tras commit. PASS.
- DB caída a mitad: login 503 en español; DB vuelve sin reiniciar la
  app y login OK. PASS.
- Pendiente: producción Render/Neon y móvil de Pablo.

## Despliegue
Subir los 7 archivos a la raíz del repo `forti-pablo`, Render Manual
Deploy conservando Environment, verificar `/health` version 24,
`poolerFix:true`, `dbReady:true`. Pablo instala la APK encima.
