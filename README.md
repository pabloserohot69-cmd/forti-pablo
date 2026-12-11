# Monstruito v26 — perfil, nube, chat, Cartas, seguridad

Editar foto de perfil/portada con recorte, galería, mensajes en la nube
con reintentos, chat móvil corregido, fuera Arena/Zombis, Póker compacto
y Monstruito Cartas online, historias agrupadas sin duplicados, feed sin
contenido de prueba, diseño oscuro estilo referencia con identidad
Monstruito, seguridad (CSP, CORS, rate limits, tokens, PBKDF2 600k),
privacidad de publicación, cápsulas, recuerdos, trivia, PWA.
Health version 26, `profileEdit/cloudMessages/cartas/security26:true`,
`game/zombie:false`. APK `monstruito-android-v24.apk` (24.0/code 24).
Informe completo: `README-MONSTRUITO-V26.md`; FCM: `README-FCM.md`
(no activo sin google-services.json/librerías/Render FCM_*).

Servidor: 7 archivos (`server.py`, `index.html`, `Dockerfile`,
`render.yaml`, `requirements.txt`, `README.md`, `monstruito.webp`).
Despliegue: subir a la raíz de `forti-pablo`, Render Manual Deploy
conservando Environment, verificar `/health` version 26 y `dbReady:true`.
No tocar `gbal-relay`.
