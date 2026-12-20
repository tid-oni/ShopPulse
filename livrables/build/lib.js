// Outils communs aux générateurs de livrables (rapport, fiche de contribution, slides).
// Les résultats viennent de resultats/*.json ; seuls des réglages et quelques durées ou proportions sont écrits dans les textes.
const fs = require("fs");
const path = require("path");

const ROOT = path.resolve(__dirname, "..", "..");
const RES = path.join(ROOT, "resultats");
const DOCS = path.join(ROOT, "docs");
const OUT = path.join(ROOT, "livrables");

function readJson(file, fallback = null) {
  const p = path.isAbsolute(file) ? file : path.join(RES, file);
  if (!fs.existsSync(p)) return fallback;
  return JSON.parse(fs.readFileSync(p, "utf-8"));
}

// Données : chiffres_cles.json est la source unique ; les autres fichiers le complètent.
function loadData() {
  const C = readJson("chiffres_cles.json");
  if (!C) throw new Error("resultats/chiffres_cles.json introuvable : lancer spark.jobs.lake_stats");
  return {
    C,
    ml: C.ml_metrics || readJson("ml_metrics.json"),
    rejeu: C.rejeu_v2 || readJson("rejeu_v2.json"),
    rgpd: C.rgpd_demo || readJson("rgpd_demo.json"),
    quality: C.quality_last_run || readJson("quality_last_run.json"),
    importances: readJson("ml_importances.json", []),
    live: C.scoring_temps_reel || readJson("scoring_temps_reel.json"),
    flush: C.fin_de_flux || readJson("fin_de_flux.json"),
    droits: readJson("droits_minio.json"),
    openmetadata: readJson("openmetadata.json"),
    tests: testReport(),
    catalogue: readJson(path.join(DOCS, "catalogue", "catalogue.json"), []),
  };
}

// Bilan des tests : rapport JUnit écrit par « pytest --junitxml=resultats/tests.xml »
function testReport() {
  const p = path.join(RES, "tests.xml");
  if (!fs.existsSync(p)) return null;
  const get = (k) => Number((fs.readFileSync(p, "utf-8").match(new RegExp(`\\b${k}="(\\d+)"`)) || [])[1]);
  return { tests: get("tests"), echecs: get("failures") + get("errors") };
}

const NBSP = " ";
// 10593125 -> "10 593 125" (espace insécable, typographie française)
function int(n) {
  if (n === null || n === undefined || Number.isNaN(n)) return "n.d.";
  return Math.round(n).toString().replace(/\B(?=(\d{3})+(?!\d))/g, NBSP);
}
function dec(x, d = 2) {
  if (x === null || x === undefined) return "n.d.";
  const [a, b] = Number(x).toFixed(d).split(".");
  return int(Number(a)) + (b ? "," + b : "");
}
function pct(x, d = 2) {
  if (x === null || x === undefined) return "n.d.";
  return dec(x * 100, d) + NBSP + "%";
}
function millions(x, d = 2, unit = "M$") {
  return dec(x / 1e6, d) + NBSP + unit;
}
function bytes(n) {
  if (n >= 1e8) return dec(n / 1e9, 2) + NBSP + "Go";
  if (n >= 1e5) return dec(n / 1e6, 1) + NBSP + "Mo";
  return dec(n / 1e3, 1) + NBSP + "Ko";
}
// Typographie française du texte courant : pas de ligne qui commence par « ; », « : » ou « % », ni de nombre coupé
function fr(text) {
  return String(text).replace(/ (?=[;:!?%»])/g, NBSP).replace(/« /g, "«" + NBSP)
    .replace(/(\d) (?=\d{3}(?!\d))/g, "$1" + NBSP).replace(/->/g, "→");
}
function date(s) { // "2019-10-24" -> "24/10/2019"
  const m = String(s).match(/(\d{4})-(\d{2})-(\d{2})/);
  return m ? `${m[3]}/${m[2]}/${m[1]}` : String(s);
}

function dateTime(s) { // "2019-10-31 22:59:21" -> "31/10/2019 à 22:59:21"
  const m = String(s).match(/\d{4}-\d{2}-\d{2}[ T](\d{2}:\d{2}:\d{2})/);
  return m ? `${date(s)} à ${m[1]}` : date(s);
}

// Dimensions d'une image PNG (pour conserver le ratio)
function pngSize(file) {
  const b = fs.readFileSync(file);
  return { width: b.readUInt32BE(16), height: b.readUInt32BE(20) };
}

function capture(name) {
  const p = path.join(DOCS, "captures", `${name}.png`);
  return fs.existsSync(p) ? p : null;
}

module.exports = { ROOT, RES, DOCS, OUT, readJson, loadData, int, dec, pct, millions, bytes, date, dateTime, fr, pngSize, capture, NBSP };
