// Carga el dataset de ContentFlow en la base "contentflow" de MongoDB Atlas.
// Uso (desde la carpeta que contiene "datos/"):
//   docker run --rm -it -v "$(pwd)/datos:/datos" mongo:8.0 \
//     mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <tu-usuario> --file /datos/cargar.js
const fs = require("fs");
db = db.getSiblingDB("contentflow");

const colecciones = ["usuarios", "publicaciones", "reacciones", "comentarios", "campanas"];
for (const nombre of colecciones) {
  const documentos = JSON.parse(fs.readFileSync(`/datos/${nombre}.json`, "utf8"));
  db.getCollection(nombre).drop();
  db.getCollection(nombre).insertMany(documentos);
  print(`${nombre}: ${db.getCollection(nombre).countDocuments()} documentos`);
}
