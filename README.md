# Forti servidor (online, persistente v6)

Backend en Python + Postgres persistente (Neon) en producción, o SQLite local
para pruebas. No es el código PHP inseguro de Forti/Nuenti; es implementación
nueva inspirada en sus pantallas, sin marca TUENTI/NUENTI.

Las fotos se guardan como data URI base64 dentro de la base de datos, así que
con Postgres persistente también persisten perfil, tablón y álbumes, junto con
usuarios, sesiones, comentarios, me gusta, amigos, mensajes privados,
notificaciones y chat por países. Las salas del juego Arena de Estrellas
siguen en memoria (una partida en curso se pierde si el servidor reinicia,
pero las cuentas no).

## Persistencia elegida: Neon Postgres (gratis)

- Render Postgres gratis caduca a los 30 días: descartado para cuentas reales.
- Supabase gratis pausa el proyecto tras 1 semana sin actividad: descartado.
- Turso gratis (5 GB SQLite) archiva bases inactivas: posible, pero exige
  cliente libSQL y token propio.
- **Neon gratis**: sin fecha de caducidad, 1 GB por proyecto, 100 CU-horas/mes,
  se suspende tras 5 min sin uso y despierta solo con la siguiente consulta.
  Con fotos base64, 1 GB da para miles de fotos reducidas; si se llena, las
  escrituras fallan pero los datos no se borran.

## Despliegue (lo hace el agente con navegador, cuenta de Pablo)

1. Crear cuenta/proyecto en Neon (login con Google o GitHub, sin tarjeta),
   proyecto `forti-pablo`, región Europa (Frankfurt si está disponible).
2. Copiar la cadena de conexión **pooled** de Neon. Es un secreto: va solo en
   Render > servicio `forti-pablo` > Environment > `DATABASE_URL`.
   Nunca en GitHub, nunca en el chat.
3. Subir a la raíz del repo GitHub `forti-pablo`: `server.py`, `index.html`,
   `Dockerfile`, `render.yaml`, `requirements.txt`, `README.md`.
4. En Render: Manual Deploy > Deploy latest commit.
5. Verificar `https://forti-pablo.onrender.com/health` →
   `{"ok":true,"version":6,"chat":true,"game":true,"persistent":true,"db":"postgres",...}`
6. Prueba real de persistencia: registrar una cuenta, publicar foto y chat,
   reiniciar/redeployar el servicio en Render y volver a iniciar sesión con
   la misma cuenta. Solo entonces se afirma persistencia en producción.

La APK v5 ya sirve: apunta a `https://forti-pablo.onrender.com` y no hay que
configurar nada en el móvil. Ojo: las cuentas creadas antes de este cambio
vivían en el SQLite temporal de Render y no se pueden migrar; hay que
registrarse una vez más tras el despliegue v6, y esa cuenta ya queda guardada.

Local (SQLite temporal): `PORT=8765 python3 server.py`
Local con Postgres: `DATABASE_URL=postgresql://... PORT=8765 python3 server.py`
(dependencia: `pip install -r requirements.txt`)

## Chat por países (v3)

Salas: Internacional, España, México, Argentina, Colombia, Chile, Perú,
Venezuela, Ecuador, Bolivia, Paraguay, Uruguay, Guatemala, Cuba, República
Dominicana, Honduras, Nicaragua, El Salvador, Costa Rica, Panamá, Puerto Rico,
EE. UU., Brasil y Resto del mundo. Presencia en línea (45 s), historial 100
mensajes, anti-spam 5/10 s, reportar/bloquear/borrar propio.

## Juego Arena de Estrellas (v5)

Salas privadas con código y públicas, hasta 8 jugadores, 90 s,
estrellas/minas/burbujas validadas en servidor.
