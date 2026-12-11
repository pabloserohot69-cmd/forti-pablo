# Monstruito v20 — aviso de conexión que no bloquea + directos

APK: `monstruito-android-v18.apk`, Monstruito 18.0, versionCode 18, paquete
`com.pablo.forti` (instalar encima), 182 KB, md5 `bda8ac74904c7998b2f84b8c17a04741`.
Servidor: `server-v20/` (7 archivos con `monstruito.webp`), `/health` version 20, `connFix:true`.

## Por qué salía todo el rato «Conectando con el servidor»
No era que el servidor estuviera caído: en producción `/health` respondía
en 0,3–0,6 s y CORS desde `https://monstruito.app` era correcto. Era el
aviso: modal a pantalla completa sin límite, mostrado por cada petición
lenta (>2,5 s), con reintentos encadenados (65 s ×3 + despertar servidor
9 intentos ×16 s = minutos) y peticiones simultáneas que lo reabrían.
Además el chat con copia guardada se marcaba «sin conexión / 0 en línea»
antes de intentar conectar.

## Arreglo
- Aviso pequeño arriba, no modal: se quita solo a los 12 s, no reaparece
  durante 45 s, botones «Seguir viendo» y «Reintentar».
- Lecturas con copia (tablón, chat, mensajes, gente, directos…) ya no
  muestran aviso; conexión en segundo plano.
- Timeouts acotados: petición 20 s, despertar servidor 4 intentos y nunca
  lanza ni bloquea. Chat con caché muestra «conectando…», no sin conexión.
- Servidor: timeout de pool Neon tratado como conexión caída (503
  reintentable), espera de conexión 8 s.
- Directos: la pantalla se dibuja al instante y la lista llega después;
  «Empezar directo» siempre activo y explica el paso; permiso nativo de
  cámara/micrófono antes de la vista previa, con explicación accionable
  si se deniega (Ajustes > Aplicaciones > Monstruito > Permisos);
  cámara a 480×854 para arrancar antes; timeout de cámara 15 s con
  mensaje claro; estado visible al crear el directo.

## Pruebas
- Simulación cliente: lectura lenta sin aviso, aviso con botones,
  seguir viendo lo quita, no reaparece en polls, servidor caído falla
  acotado (~3 s), recupera y chat conecta. PASS.
- Directo simulado: permiso denegado/concedido/getUserMedia denegado. PASS.
- Servidor local: health v20, registro 2 usuarios, chat, historial,
  tablón, crear/listar/unirse/terminar directo. PASS. JS y Python OK.
- Pendiente real: cámara y directo en el móvil de Pablo y entre 2 móviles.

## Despliegue
1. Subir a raíz del repo `forti-pablo` los 7 archivos de `server-v20/`.
2. Render Manual Deploy conservando Environment. No tocar `gbal-relay`.
3. Verificar `/health`: `version:20, connFix:true, persistent:true, db:"postgres"`.
4. Pablo instala la APK encima: la app abre con lo guardado sin modal;
   Directos > Probar mi cámara > aceptar permisos > Empezar directo.
