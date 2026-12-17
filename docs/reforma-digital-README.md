# sismo-cli

[sismo-cli](https://github.com/AbrahamCete/sismo-cli), de AbrahamCete (MIT): consulta terremotos
recientes y vigilancia sísmica en España a partir de las fuentes públicas de IGN Sismología
(`www.ign.es`), con salida JSON por defecto y códigos de salida estables. Incluye terremotos
recientes en España y alrededores, Canarias, Antártida y destacados mundiales (`recent`), búsqueda
geográfica por radio Haversine (`near`), vigilancia sísmica de Canarias con enlaces a señales
sísmicas (`canarias`), lectura del feed oficial GeoRSS XML de los últimos 10 días (`feed`),
consulta de detalle por identificador de evento `evid` (`event`) y servidor MCP (`mcp`). Produce
binarios autónomos de Go (`CGO_ENABLED=0`) sin dependencias externas de Go para Linux, macOS y
Windows (enlazado estático en Linux; bibliotecas estándar del SO en macOS/Windows); para usarlo en
local, sigue su README.

No necesita cuenta ni clave de API y no guarda sesiones, cookies ni ficheros en la máquina. Solo lee
mediante peticiones HTTP `GET`: ninguna orden modifica nada. Tampoco instala servicios en segundo
plano ni abre navegadores, bloquea redirecciones que cambien de esquema, host o puerto, y nunca
intenta saltarse CAPTCHAs ni protecciones anti-bot.

`sismo mcp` sirve un servidor MCP por stdio con cinco herramientas de solo lectura
(`readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, `openWorldHint: true`):
`sismo_recent`, `sismo_near`, `sismo_canarias`, `sismo_feed` y `sismo_event`. Un agente lo arranca
en local con `{"command": "sismo", "args": ["mcp"]}`.

## Límites y fuente de datos

- Usa dos fuentes públicas sin autenticación del Instituto Geográfico Nacional en
  `https://www.ign.es`:
  - El feed oficial GeoRSS XML de los últimos 10 días (`/ign/RssTools/sismologia.xml`).
  - El paquete público del visor sísmico (`/web/resources/sismologia/tproximos/todos_visualizadores.js`),
    que expone los conjuntos `tproximos` (España y entorno, ~30 días), `tproximos_canarias`
    (Canarias, ~90 días), `tproximos_antartida` (Antártida, ~1 año) y `tmundiales` (eventos
    mundiales destacados).
- `SISMO_BASE_URL` está restringido a `localhost` ASCII o IPs loopback (`127.0.0.1`, `[::1]`) sin
  credenciales, query, fragmento ni puerto vacío, únicamente para pruebas locales.
- **Alcance honesto de la vigilancia volcánica**: los datos de Canarias reflejan sismicidad
  registrada por la Red Sísmica Nacional y enlaces a señales sísmicas (`onda`); estos endpoints no
  publican ningún nivel oficial de alerta volcánica (semáforo volcánico).
- El visor JS (`todos_visualizadores.js`) tiene caché CDN de hasta ~2 minutos y es un artefacto de
  visor web, no una API REST versionada; el feed GeoRSS XML (`feed`) es el contrato más estable.
- La normalización extrae las variables JS con un analizador consciente de comentarios, cadenas y
  llaves (sin expresiones regulares frágiles), admite `depth` como cadena, número o `null`, recorta
  valores en blanco en `intensidad`/`tipoint`, valida que `signal_url` use `http`/`https`, emite
  fechas en RFC 3339 UTC (`time_utc`) y hora local oficial IANA (`Europe/Madrid` o
  `Atlantic/Canary`), y sustituye con aviso en `quality_notes` los marcadores centinela de hora
  local del servidor (como `1999-01-01 00:00:00`).
- Ante errores transitorios `5xx`/red reintenta como máximo una vez respetando `Retry-After` en
  `503` con límite acotado; ante `403` o `429` clasifica en cabeceras y se detiene sin reintentar.
- Los datos proceden del Instituto Geográfico Nacional (`www.ign.es`) y están sujetos a revisión
  continua del análisis sísmico.

## Solapes

No se ha encontrado otro servidor MCP ni CLI mantenida de IGN Sismología en `packages/` ni en
`clis/`.

## Qué obliga a actualizarla

- Cambios en la URL o estructura de variables del paquete `todos_visualizadores.js` del visor del
  IGN (`tproximos`, `tproximos_canarias`, `tproximos_antartida`, `tmundiales`).
- Cambios en el esquema o formato de fecha/descripción del feed GeoRSS XML
  `/ign/RssTools/sismologia.xml`.
- Al revisar actualizaciones de `upstream/`, comprueba que `listTools()` y `handleToolCall()` en
  `internal/mcp/server.go`, junto con los métodos y el host en `internal/sismo/client.go`, mantienen
  únicamente consultas `GET` de solo lectura y que `go.mod` sigue sin dependencias externas.
