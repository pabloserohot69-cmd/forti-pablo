# Monstruito v27 — FCM cliente + Secret File

Cliente Android con Firebase Messaging 24.1.0 oficial (app
`com.pablo.forti`, proyecto `optica-cdceb`): token registrado en
`push_tokens`, servicio `MonstruitoFcmService`, canales
`monstruito_mensajes`/`monstruito_avisos`, toque abre
conversación/pantalla. APK `monstruito-android-v25.apk` (27.0/code 27,
misma firma, instala encima).

Servidor: credencial FCM desde env `FCM_SERVICE_ACCOUNT_JSON` **o**
Render Secret File `/etc/secrets/firebase-service-account.json`
(nombre del archivo: `firebase-service-account.json`), además de
`FCM_PROJECT_ID`. `/health` `version:27, fcmClient:true` y
`pushFcm:true` **solo** si proyecto + credencial válida están
presentes; con solo `FCM_PROJECT_ID`, `pushFcm:false`.

Despliegue: subir los 7 archivos de `server-v27/` a la raíz de
`forti-pablo`, Render Manual Deploy conservando Environment/Secret
Files, verificar `/health` version 27, `fcmClient:true`,
`dbReady:true` y `pushFcm` según secreto. No tocar `gbal-relay`.
Informe: `README-MONSTRUITO-V27.md`.
