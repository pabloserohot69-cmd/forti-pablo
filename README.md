# Forti servidor (online)
Backend seguro en Python stdlib + SQLite. No es el código PHP inseguro de Forti/Nuenti; es implementación nueva inspirada en sus pantallas, sin marca TUENTI/NUENTI.
## Desplegar en Render (paso de Pablo)
1. Sube esta carpeta `server/` a un repo de tu GitHub (ej. forti-server).
2. En Render: New > Blueprint/Web Service > conecta ese repo, Docker, plan Free, nombre `forti-pablo`.
3. Cuando Render dé la URL (prevista https://forti-pablo.onrender.com), abre /health y comprueba {"ok":true}.
4. En la APK: Ajustes > Conexión > Online, dirección esa URL, Guardar, regístrate de nuevo. Otro móvil hace lo mismo y ya os veis.
Aviso: en plan gratuito Render duerme tras inactividad y /tmp se borra al reiniciar: cuentas/fotos online pueden perderse. Para datos duraderos hace falta disco/base de datos persistente de pago o similar.
Local: `PORT=8765 python3 server.py` y abre http://localhost:8765

## Chat por países (v3)
Salas: Internacional, España, México, Argentina, Colombia, Chile, Perú, Venezuela, Ecuador, Bolivia, Paraguay, Uruguay, Guatemala, Cuba, República Dominicana, Honduras, Nicaragua, El Salvador, Costa Rica, Panamá, Puerto Rico, EE. UU., Brasil y Resto del mundo. Presencia en línea (45 s), historial 100 mensajes, anti-spam 5/10 s, reportar/bloquear/borrar propio. En modo online también suben fotos reales al servidor (perfil, tablón y álbumes) y las ven otros usuarios registrados.
