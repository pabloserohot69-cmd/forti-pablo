# Monstruito v19 — optimización profunda

La causa principal de lentitud era enviar fotos/vídeos/adjuntos base64 dentro del JSON de feed, historias, conversaciones y chat. En v19 la media se guarda una vez como blob direccionado por contenido (`media_blobs`) y las listas solo llevan URLs firmadas `/media/<hash>` cacheables (ETag/304, Range, miniaturas `?w=` reales). Los data URI antiguos se migran en segundo plano por lotes al arrancar; si Backblaze B2 se configura, las subidas nuevas siguen yendo al bucket. Sin preflight `/health` antes de cada acción, lecturas idénticas deduplicadas, feed caché + revalidación sin repintar toda la pantalla, listas paginadas más cortas y consultas agrupadas (grupos/encuestas/eventos/guardados/conversaciones). Diseño, scroll y directos con vista previa de v18 intactos.

Despliegue: subir los 7 archivos (incluye `monstruito.webp`) de esta carpeta a la raíz del repo y Manual Deploy en Render conservando Environment; verificar `/health` version 19, perf19/mediaUrls/mediaThumbs true, persistent true, db postgres. APK: `monstruito-android-v17.apk` (versionCode 17), se instala encima.

Límites honestos gratis: Render Free duerme tras ~15 min sin uso (primer arranque hasta ~1 min) y Neon suspende tras ~5 min (despierta en la primera consulta). Ningún keepalive gratuito garantiza servidor siempre despierto; la app muestra pantalla de conexión solo si tarda >2,5 s y reintenta lecturas seguras.

# Base servidor v8 (v7 + póker online con fichas virtuales)

Backend Python. Cuentas/chat en Postgres persistente (Neon, `DATABASE_URL`)
o SQLite local para pruebas. Fotos: si hay almacén S3-compatible configurado
(Cloudflare R2 o Backblaze B2) las fotos nuevas de perfil/tablón/álbumes van
al bucket y en la DB queda solo la clave; sin S3 se guardan base64 en la DB
como en v6. Las fotos antiguas base64 se siguen viendo en ambos modos.
No es el código PHP inseguro de Nuenti; sin marca TUENTI/NUENTI en la interfaz.

Capacidad gratis aprox.: Neon 1 GB (cuentas/chat, miles de usuarios) +
bucket 10 GB (fotos JPEG reducidas a máx. 1080 px, ~150-400 KB cada una:
unas 25.000-60.000 fotos).

## Aviso importante: R2 pide método de pago; B2 no

- **Cloudflare R2**: 10 GB/mes gratis, 1M escrituras y 10M lecturas/mes,
  descarga gratis. PERO activar R2 exige añadir tarjeta o PayPal aunque el
  uso sea gratis (verificación; si se pasa del límite, cobra). Sin método de
  pago no hay forma de activarlo.
- **Backblaze B2 (alternativa sin tarjeta)**: primeros 10 GB gratis sin
  tarjeta, S3-compatible, descarga gratis hasta 3x lo almacenado al mes.
  Es la vía recomendada si Pablo no quiere meter tarjeta. El código es el
  mismo; solo cambian endpoint/región/claves.
- Tigris: 5 GB gratis sin tarjeta, pero solo 10.000 escrituras/mes.

## Variables de entorno (solo en Render > Environment, nunca en GitHub)

| Variable | R2 | B2 |
|---|---|---|
| `DATABASE_URL` | cadena pooled de Neon | igual |
| `S3_ENDPOINT` | `https://<account_id>.r2.cloudflarestorage.com` | `https://s3.<region>.backblazeb2.com` |
| `S3_BUCKET` | `forti-fotos` | `forti-fotos` |
| `S3_ACCESS_KEY_ID` | Access Key ID del token R2 | keyID de la application key |
| `S3_SECRET_ACCESS_KEY` | Secret Access Key del token R2 | applicationKey |
| `S3_REGION` | `auto` | la región del bucket, ej. `eu-central-003` |
| `S3_PUBLIC_BASE_URL` | opcional, ej. `https://pub-<id>.r2.dev` | opcional; vacío = servir vía `/photo/<clave>` |

Sin las variables `S3_*` el servidor funciona como v6 (fotos en DB).
Las claves nunca van en la APK ni en el cliente: sube el servidor,
autenticado, tras validar que es imagen real y re-codificar a JPEG
reducido sin metadatos. Nombre de objeto aleatorio de 128 bits.
Si `S3_PUBLIC_BASE_URL` está vacía, las fotos se sirven por el propio
servidor en `/photo/<clave>` (bucket privado); con base pública se sirven
directas del bucket (bucket público de lectura, ahorra ancho de banda de
Render). En ambos casos quien tenga la URL puede ver la foto: no subir
fotos sensibles.

## Despliegue (lo hace el agente con navegador, cuenta de Pablo)

No desplegar hasta que los despliegues v6 (Neon) y v7 (fotos) estén
verificados, para no pisarlos. Esta v8 incluye todo lo de v7. Después:

1. Bucket: opción sin tarjeta (recomendada): cuenta en Backblaze con el
   correo/Google de Pablo, crear bucket privado `forti-fotos`, crear
   application key con acceso solo a ese bucket (lectura/escritura/borrado),
   anotar endpoint S3 y región que muestra B2.
   Opción R2: cuenta Cloudflare, activar R2 (pedirá tarjeta/PayPal aunque
   sea gratis: solo si Pablo acepta meter método de pago), crear bucket
   `forti-fotos`, crear token API R2 de lectura/escritura sobre ese bucket.
2. En Render > servicio `forti-pablo` > Environment: pegar las variables
   `S3_*` de la tabla. Nunca en GitHub ni en el chat.
3. Subir a la raíz del repo GitHub `forti-pablo`: `server.py`,
   `index.html`, `Dockerfile`, `render.yaml`, `requirements.txt`,
   `README.md` (los de esta carpeta v8).
4. Render: Manual Deploy > Deploy latest commit.
5. Verificar `https://forti-pablo.onrender.com/health` ->
   `{"ok":true,"version":8,"chat":true,"game":true,"poker":true,"persistent":true,"db":"postgres","photo_storage":"r2",...}`
6. Prueba real: registrar/entrar, subir foto de perfil, de tablón y de
   álbum, verlas desde otra cuenta, redeployar el servicio y comprobar que
   la cuenta y las fotos siguen. Solo entonces se afirma en producción.

APK: para el póker hace falta la v6 (`forti-android-v6.apk`, versionCode 6),
porque la interfaz va dentro de la APK. Apunta a
`https://forti-pablo.onrender.com`, online por defecto, sin configurar nada,
y se instala encima de la v5. La v5 sigue sirviendo para todo lo demás,
pero no tiene la pantalla de póker. Ojo: entregar la APK v6 a Pablo solo
cuando el servidor v8 esté desplegado y verificado; antes, el póker daría
error de acción no válida contra el servidor v6/v7.

## Póker online (Texas Hold'em, fichas virtuales)

- Mesas públicas y privadas con código, 2-6 jugadores, ciegas 10/20,
  sentarse con 200-2.000 fichas, banca inicial 5.000 y recarga gratuita
  de 1.000 si la banca baja de 500 (máximo una vez por hora).
  Sin dinero real ni apuestas reales.
- Servidor autoritativo: baraja y reparto en servidor, cartas propias
  privadas (las ajenas solo se revelan en showdown si no se retiraron),
  flop/turn/river, pasar/igualar/subir/retirarse/all-in, botes laterales,
  evaluación de manos completa con desempates, turno de 30 s con
  paso/retirada automática, emotes de lista blanca.
- Saldo persistente en DB (tabla `poker_chips`): banca fuera de mesa +
  fichas en mesa en escrow, recuperables si el servidor reinicia y la
  sala desaparece. Las salas y la mano en curso viven en memoria: si
  Render reinicia en mitad de una mano, esa mano se pierde (las fichas
  en pila se recuperan; lo ya apostado en el bote de esa mano, no).

Local sin S3: `PORT=8765 python3 server.py`
Local con S3: añadir las variables `S3_*` de arriba.
Dependencias: `pip install -r requirements.txt` (psycopg + Pillow;
el cliente S3 es SigV4 con stdlib, sin boto3).

## v9: móvil + velocidad
Long-polling en chat y privados (`wait:1`, máx 20 s, bus de eventos en
memoria: una sola instancia en Render free), presencia en memoria,
gzip, keep-alive HTTP/1.1, pool de conexiones Postgres, índices,
`knownPhotos` (no reenviar avatares base64 ya cacheados),
notificaciones `light`, mensajes incrementales con `since` y ticks
de leído (`peerRead`). `/health` → `version:9, fast:true, longpoll:true`.


## v14 — rediseño móvil moderno
Interfaz móvil moderna (navegación inferior flotante, cabecera compacta con mascota, tarjetas grandes, chat moderno, teclado seguro, claro/oscuro). Health: version 13, modernMobile true. Desplegar tras v12 y verificar en dos móviles.
