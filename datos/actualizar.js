const srcDb = db.getSiblingDB("contentflow");
const dstDb = db.getSiblingDB("contentflow_analitica");

srcDb.publicaciones.createIndex({ usuario_id: 1 });
srcDb.reacciones_limpias.createIndex({ publicacion_id: 1 });
srcDb.reacciones_limpias.createIndex({ usuario_id: 1 });
srcDb.comentarios.createIndex({ publicacion_id: 1 });
srcDb.comentarios.createIndex({ usuario_id: 1 });
srcDb.campanas.createIndex({ publicaciones_asociadas: 1 });

print("Índices creados correctamente.");

function ejecutarProceso(nombre, proceso) {
  print("\n====================================");
  print("INICIANDO: " + nombre);
  print("====================================");

  const inicio = new Date();

  try {
    proceso();
    const segundos = (new Date() - inicio) / 1000;
    print("FINALIZADO: " + nombre);
    print("Tiempo: " + segundos + " segundos");
  } catch (error) {
    print("ERROR EN: " + nombre);
    print(error);
    throw error;
  }
}

function logStep(step, label, beforeCount, afterCount) {
  const diff =
    typeof beforeCount === "number" && typeof afterCount === "number"
      ? afterCount - beforeCount
      : null;
  const diffTxt = diff === null ? "N/A" : `${diff >= 0 ? "+" : ""}${diff}`;
  print(`[${step}] ${label}: antes=${beforeCount} | despues=${afterCount} | delta=${diffTxt}`);
}

// Sincroniza una colección temporal (en contentflow) hacia contentflow_analitica
// reemplazando el contenido completo para garantizar idempotencia sin duplicados.
function sincronizarColeccion(tmpCollName, targetCollName) {
  const tmpColl = srcDb.getCollection(tmpCollName);
  const targetColl = dstDb.getCollection(targetCollName);
  const docs = tmpColl.find().toArray();

  targetColl.deleteMany({});
  if (docs.length > 0) {
    targetColl.insertMany(docs, { ordered: false });
  }

  tmpColl.drop();
  return targetColl.countDocuments();
}

const reaccionesRaw = srcDb.reacciones.countDocuments();
const reaccionesLimpias = srcDb.reacciones_limpias.countDocuments();
logStep("T1", "Reacciones deduplicadas (NiFi -> reacciones_limpias)", reaccionesRaw, reaccionesLimpias);

const comentariosTotal = srcDb.comentarios.countDocuments();
const comentariosValidos = srcDb.comentarios.countDocuments({
  comentario: { $type: "string", $regex: /\S/ }
});
logStep("T2", "Comentarios no vacios", comentariosTotal, comentariosValidos);

const usuariosTotal = srcDb.usuarios.countDocuments();
const paisesUnicos = srcDb.usuarios.distinct("pais");
logStep("T3", `Usuarios y paises previos (${paisesUnicos.join(", ")})`, usuariosTotal, usuariosTotal);

const publicacionesTotal = srcDb.publicaciones.countDocuments();
const fechasConvertibles = srcDb.publicaciones.countDocuments({
  fecha_publicacion: { $ne: null }
});
logStep("T4", "Fechas convertibles a Date en publicaciones", publicacionesTotal, fechasConvertibles);

ejecutarProceso("AGREGACIÓN 1: INTERACCIONES_PUBLICACION", () => {
  srcDb.publicaciones.aggregate([
    {
      $addFields: {
        fecha_dt: {
          $cond: [
            { $eq: [{ $type: "$fecha_publicacion" }, "date"] },
            "$fecha_publicacion",
            { $toDate: "$fecha_publicacion" }
          ]
        }
      }
    },
    {
      $lookup: {
        from: "reacciones_limpias",
        localField: "_id",
        foreignField: "publicacion_id",
        as: "reacciones_docs"
      }
    },
    {
      $lookup: {
        from: "comentarios",
        let: { pubId: "$_id" },
        pipeline: [
          {
            $match: {
              $expr: {
                $and: [
                  { $eq: ["$publicacion_id", "$$pubId"] },
                  { $eq: [{ $type: "$comentario" }, "string"] },
                  {
                    $gt: [
                      {
                        $strLenCP: {
                          $trim: { input: "$comentario" }
                        }
                      },
                      0
                    ]
                  }
                ]
              }
            }
          }
        ],
        as: "comentarios_docs"
      }
    },
    {
      $project: {
        _id: 1,
        categoria: 1,
        tipo: 1,
        fecha_publicacion: "$fecha_dt",
        hora: { $hour: "$fecha_dt" },
        reacciones: { $size: "$reacciones_docs" },
        comentarios: { $size: "$comentarios_docs" },
        interacciones: {
          $add: [
            { $size: "$reacciones_docs" },
            { $size: "$comentarios_docs" }
          ]
        }
      }
    },
    { $out: "tmp_interacciones_publicacion" }
  ], { maxTimeMS: 120000 }).toArray();

  const totalGuardados = sincronizarColeccion("tmp_interacciones_publicacion", "interacciones_publicacion");
  print("Publicaciones guardadas en contentflow_analitica: " + totalGuardados);
});

const mapaPaises = {
  "chile": "Chile",
  "argentina": "Argentina",
  "peru": "Perú",
  "perú": "Perú",
  "colombia": "Colombia",
  "mexico": "México",
  "méxico": "México",
  "ecuador": "Ecuador"
};

ejecutarProceso("AGREGACIÓN 2: ACTIVIDAD_USUARIO", () => {
  srcDb.usuarios.aggregate([
    {
      $lookup: {
        from: "publicaciones",
        localField: "_id",
        foreignField: "usuario_id",
        as: "pubs_docs"
      }
    },
    {
      $lookup: {
        from: "reacciones_limpias",
        localField: "_id",
        foreignField: "usuario_id",
        as: "reac_docs"
      }
    },
    {
      $lookup: {
        from: "comentarios",
        let: { userId: "$_id" },
        pipeline: [
          {
            $match: {
              $expr: {
                $and: [
                  { $eq: ["$usuario_id", "$$userId"] },
                  { $eq: [{ $type: "$comentario" }, "string"] },
                  { $gt: [{ $strLenCP: { $trim: { input: "$comentario" } } }, 0] }
                ]
              }
            }
          }
        ],
        as: "com_docs"
      }
    },
    {
      $addFields: {
        pais_limpio: {
          $trim: { input: { $ifNull: ["$pais", ""] } }
        },
        total_interacciones: {
          $add: [
            { $size: "$pubs_docs" },
            { $size: "$reac_docs" },
            { $size: "$com_docs" }
          ]
        }
      }
    },
    {
      $addFields: {
        pais_cap: {
          $cond: [
            { $gt: [{ $strLenCP: "$pais_limpio" }, 0] },
            {
              $concat: [
                { $toUpper: { $substrCP: ["$pais_limpio", 0, 1] } },
                {
                  $toLower: {
                    $substrCP: [
                      "$pais_limpio",
                      1,
                      { $subtract: [{ $strLenCP: "$pais_limpio" }, 1] }
                    ]
                  }
                }
              ]
            },
            "Desconocido"
          ]
        }
      }
    },
    {
      $project: {
        _id: 1,
        nombre: 1,
        pais: {
          $switch: {
            branches: Object.entries(mapaPaises).map(([k, v]) => ({
              case: { $eq: [{ $toLower: "$pais_limpio" }, k] },
              then: v
            })),
            default: "$pais_cap"
          }
        },
        dispositivo: 1,
        interacciones: "$total_interacciones",
        segmento: {
          $switch: {
            branches: [
              { case: { $gte: ["$total_interacciones", 40] }, then: "Alto" },
              { case: { $gte: ["$total_interacciones", 10] }, then: "Medio" },
              { case: { $gte: ["$total_interacciones", 1] }, then: "Bajo" }
            ],
            default: "Inactivo"
          }
        }
      }
    },
    { $out: "tmp_actividad_usuario" }
  ], { maxTimeMS: 120000 }).toArray();

  const totalGuardados = sincronizarColeccion("tmp_actividad_usuario", "actividad_usuario");
  print("Usuarios guardados en contentflow_analitica: " + totalGuardados);
});

ejecutarProceso("AGREGACIÓN 3: CUMPLIMIENTO_CAMPANAS", () => {
  srcDb.campanas.aggregate([
    {
      $lookup: {
        from: "publicaciones",
        localField: "publicaciones_asociadas",
        foreignField: "_id",
        as: "pubs"
      }
    },
    {
      $lookup: {
        from: "reacciones_limpias",
        let: { pubIds: { $ifNull: ["$publicaciones_asociadas", []] } },
        pipeline: [
          { $match: { $expr: { $in: ["$publicacion_id", "$$pubIds"] } } },
          { $count: "total" }
        ],
        as: "reac_agg"
      }
    },
    {
      $lookup: {
        from: "comentarios",
        let: { pubIds: { $ifNull: ["$publicaciones_asociadas", []] } },
        pipeline: [
          {
            $match: {
              $expr: {
                $and: [
                  { $in: ["$publicacion_id", "$$pubIds"] },
                  { $eq: [{ $type: "$comentario" }, "string"] },
                  { $gt: [{ $strLenCP: { $trim: { input: "$comentario" } } }, 0] }
                ]
              }
            }
          },
          { $count: "total" }
        ],
        as: "com_agg"
      }
    },
    {
      $addFields: {
        reacciones_logradas: { $ifNull: [{ $first: "$reac_agg.total" }, 0] },
        comentarios_logrados: { $ifNull: [{ $first: "$com_agg.total" }, 0] },
        meta_reacciones: { $ifNull: ["$metricas_objetivo.reacciones", 0] },
        meta_comentarios: { $ifNull: ["$metricas_objetivo.comentarios", 0] }
      }
    },
    {
      $addFields: {
        cump_reac: {
          $cond: [
            { $gt: ["$meta_reacciones", 0] },
            { $multiply: [{ $divide: ["$reacciones_logradas", "$meta_reacciones"] }, 100] },
            0
          ]
        },
        cump_com: {
          $cond: [
            { $gt: ["$meta_comentarios", 0] },
            { $multiply: [{ $divide: ["$comentarios_logrados", "$meta_comentarios"] }, 100] },
            0
          ]
        }
      }
    },
    {
      $project: {
        _id: 1,
        nombre: 1,
        reacciones_logradas: 1,
        comentarios_logrados: 1,
        meta_reacciones: 1,
        meta_comentarios: 1,
        cumplimiento_reacciones: { $round: ["$cump_reac", 1] },
        cumplimiento_comentarios: { $round: ["$cump_com", 1] },
        estado: {
          $switch: {
            branches: [
              {
                case: {
                  $and: [
                    { $gte: ["$cump_reac", 100] },
                    { $gte: ["$cump_com", 100] }
                  ]
                },
                then: "Cumplida"
              },
              {
                case: {
                  $or: [
                    { $gte: ["$cump_reac", 100] },
                    { $gte: ["$cump_com", 100] }
                  ]
                },
                then: "Parcial"
              }
            ],
            default: "No cumplida"
          }
        }
      }
    },
    { $out: "tmp_cumplimiento_campanas" }
  ], { maxTimeMS: 120000 }).toArray();

  const totalGuardados = sincronizarColeccion("tmp_cumplimiento_campanas", "cumplimiento_campanas");
  print("Campañas guardadas en contentflow_analitica: " + totalGuardados);
});

const cPub = dstDb.interacciones_publicacion.countDocuments();
const cUsr = dstDb.actividad_usuario.countDocuments();
const cCmp = dstDb.cumplimiento_campanas.countDocuments();
const totalAnaliticos = cPub + cUsr + cCmp;

logStep(
  "T5",
  "Cruces $lookup -> colecciones analiticas (pub/usr/cmp)",
  `${publicacionesTotal}/${usuariosTotal}/12`,
  `${cPub}/${cUsr}/${cCmp}`
);
logStep(
  "T6",
  "Metricas, segmentos, % (1 dec) y estados calculados",
  totalAnaliticos,
  totalAnaliticos
);
