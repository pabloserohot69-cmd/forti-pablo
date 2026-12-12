# Monstruito servidor v32 — conversaciones + login social

- Corrige `conversations` 500 determinista en Postgres producción
  (la consulta JOIN+agregado fallaba allí aunque SQLite pasaba):
  consultas simples portables y fusión en Python.
- Login social real OAuth 2.0 authorization-code + PKCE en servidor:
  Google, Facebook y GitHub. Botones solo si el proveedor tiene
  credenciales en Render Environment; sin credenciales no se muestra
  ningún botón. Ver `../README-LOGIN-SOCIAL.md`.
- `/health` `version:32`, `socialLogin:{google,facebook,github}` según
  configuración real.
- Despliegue: subir los 7 archivos de `server-v32/` a la raíz de
  `forti-pablo`, Render Manual Deploy conservando Environment/Secret
  Files, verificar `/health` version 32, `dbReady:true`, `pushFcm:true`
  y `conversations` 200 con cuenta de prueba.
