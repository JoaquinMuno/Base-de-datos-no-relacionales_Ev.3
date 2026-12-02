# ContentFlow – Explotación de datos NoSQL (Evaluación Parcial N°3, Forma A)

Pipeline sobre **MongoDB Atlas**, **Apache NiFi** y **Atlas Charts** para el caso ContentFlow:
limpia los datos de `contentflow`, construye la capa analítica `contentflow_analitica` y alimenta el
dashboard **ContentFlow – Panel de interacción** (4 KPI + 5 gráficos).

```
archivos JSON → contentflow → NiFi → actualizar.js → contentflow_analitica → Atlas Charts
```

## Contenido del repositorio

| Ruta | Descripción |
|---|---|
| `actualizar.js` | Script de mongosh: 3 aggregations con `$out` (vía `tmp_*`) → `contentflow_analitica` |
| `nifi/flujo_reacciones.json` | Flujo exportado: GetMongo → QueryRecord → PutMongoRecord |
| `docker-compose.yml` / `.env.example` | NiFi 2.0.0 en Docker (las credenciales van en un `.env` local) |
| `datos/` | Carpeta del anexo (`cargar.js` y JSON). Descomprime aquí `AnexoForma_A.zip` |
| `capturas/` | Flujo de NiFi, dashboard antes y después, filtro y logs |

## Requisitos

- Docker y Docker Compose
- Un clúster de MongoDB Atlas (M0 sirve) con un usuario de lectura y escritura, y tu IP permitida en *Network Access*
- Cuenta en Atlas Charts (incluida en Atlas)


## Pasos

### 1. Cargar los datos (base `contentflow`)

```bash
docker run --rm -it -v "$(pwd)/datos:/datos" mongo:8.0 \
  mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /datos/cargar.js
```
En PowerShell usa `-v "${PWD}/datos:/datos"`. Debe quedar: usuarios 300, publicaciones 600, reacciones 4.840, comentarios 1.600 y campanas 12.

### 2. Levantar NiFi

```bash
cp .env.example .env        # completa NIFI_USER y NIFI_PASSWORD (mínimo 12 caracteres)
docker compose up -d
```
Abre `https://localhost:8443/nifi` (acepta el certificado autofirmado).

### 3. Importar y configurar el flujo de limpieza (T1)

1. Crea un *Process Group* y súbele `nifi/flujo_reacciones.json`.
2. En *Controller Services* abre `MongoDBControllerService` y completa en la interfaz (no en el archivo):
   - **Mongo URI**: `mongodb+srv://<usuario>:<contraseña>@<TU-HOST-ATLAS>/`
   - **Database User** y **Password**
3. Habilita los tres controller services (`MongoDBControllerService`, `JsonTreeReader`, `JsonRecordSetWriter`).
4. Vacía el destino antes de correr: `db.reacciones_limpias.deleteMany({})`.
5. Inicia `QueryRecord` y `PutMongoRecord`, ejecuta `GetMongo` **una vez** (*Run Once*) y deténlo.

Resultado esperado: `contentflow.reacciones_limpias` con 4.800 documentos (4.840 menos 40 duplicadas).

### 4. Construir la capa analítica

```bash
docker run --rm -it -v "$(pwd):/app" mongo:8.0 \
  mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /app/actualizar.js
```
Crea en `contentflow_analitica`: `interacciones_publicacion` (600), `actividad_usuario` (300) y `cumplimiento_campanas` (12).
El script es **re-ejecutable**: cada ejecución reemplaza las colecciones sin duplicar datos.

> En clústeres M0 el `$out` entre bases de datos no está disponible; por eso cada aggregation escribe en `tmp_*` y `sincronizarColeccion()` reemplaza la colección final.

### 5. Dashboard en Atlas Charts

Crea **ContentFlow – Panel de interacción** con las colecciones de `contentflow_analitica`:

| ID | Gráfico | Definición |
|---|---|---|
| K1 | Number | Promedio de `interacciones` (meta ≥ 10) |
| K2 | Number | Usuarios con `interacciones` > 0 / total × 100 (meta ≥ 90%) |
| K3 | Number | Campañas «Cumplida» / total × 100 (meta ≥ 50%) |
| K4 | Number | Usuarios «Alto» / total × 100 (meta ≥ 10%) |
| V1 | Column | `categoria` × promedio de `interacciones` |
| V2 | Line | `hora` × promedio de `interacciones` |
| V3 | Table | Top 10 usuarios por `interacciones` |
| V4 | Stacked Column | `pais` × cantidad de usuarios, serie `segmento` |
| V5 | Column | `nombre` × `cumplimiento_reacciones` y `cumplimiento_comentarios` |

Agrega un **filtro de dashboard** por `categoria` y activa la actualización automática.

### 6. Prueba de automatización (antes y después)

1. Captura el dashboard (antes).
2. Inserta 20 reacciones en `contentflow.reacciones`.
3. Repite el paso 3 (vaciando `reacciones_limpias`) y el paso 4.
4. Refresca el dashboard y captura (después).

| KPI | Meta | Antes | Después |
|---|---|---|---|
| K1 Interacciones por publicación | ≥ 10 | 10,61 | 10,64 |
| K2 Usuarios activos % | ≥ 90% | 86,33% | 87,00% |
| K3 Campañas cumplidas % | ≥ 50% | 16,67% | 16,67% |
| K4 Usuarios de alta actividad % | ≥ 10% | 14,33% | 14,33% |

## Transformaciones

T1 deduplicar reacciones (NiFi) · T2 excluir comentarios vacíos · T3 normalizar país ($trim + mapa de 6 países) ·
T4 fechas de texto a Date (`$toDate`) · T5 cruces con `$lookup` · T6 interacciones, segmento, cumplimiento y estado.
El detalle con cantidades antes y después está en el informe técnico.
