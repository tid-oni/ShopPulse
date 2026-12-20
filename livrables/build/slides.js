// Support de soutenance ShopPulse (pptx) généré à partir de resultats/*.json : mêmes chiffres que le rapport.
// Usage : node livrables/build/slides.js   -> livrables/Soutenance_ShopPulse.pptx
const fs = require("fs");
const path = require("path");
const pptxgen = require("pptxgenjs");
const L = require("./lib");

const D = L.loadData();
const { C, ml, rejeu, rgpd, quality } = D;
const S = C.silver_events, G = C.gold_sessions, T = C.tables, DS = C.dataset;
const LR = ml.models.logistic_regression, GBT = ml.models.gbt;
const q = C.quarantaine_par_motif || {};
const qTotal = Object.values(q).reduce((a, b) => a + b, 0);
const rel = C.relances || {};
const qs = C.qualite_streaming || {};
const bronzeEvents = C.bronze_events ? C.bronze_events.recus : T["bronze.events"]; // reçus, avant effacement RGPD
const erased = C.bronze_events ? C.bronze_events.supprimes_rgpd : 0;
const split = (ml.split || "").replace("temporel<", "");
const live = D.live, flush = D.flush, om = D.openmetadata;
const seuil = ml.seuil_decision, GBTo = GBT.seuil_optimise_metrics;

// Palette : bleu pétrole profond (dominant), sarcelle (données), ambre (alerte panier / accent)
const COL = {
  dark: "0B3C49", teal: "1B998B", amber: "E8A33D", ink: "1F2933", muted: "5F6B7A",
  light: "F2F5F7", line: "D5DEE5", white: "FFFFFF", paleTeal: "E3F3F1", paleAmber: "FCF0DC", red: "C2410C",
};
const FONT = "Calibri";

const pres = new pptxgen();
pres.layout = "LAYOUT_WIDE"; // 13,33 x 7,5 pouces
pres.title = "ShopPulse - Soutenance";
pres.author = "Hibatallah BAETOUTY, Abdelali SAHIA";
pres.company = "EMSI";
pres.theme = { headFontFace: FONT, bodyFontFace: FONT };

// ------------------------------------------------------------------ dispositions (layouts)
pres.defineSlideMaster({
  title: "TITRE",
  background: { color: COL.dark },
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.8, y: 2.2, w: 11.7, h: 1.4, fontSize: 54, bold: true,
      color: COL.white, fontFace: FONT, valign: "bottom", align: "left", margin: 0 }, text: "" } },
    { placeholder: { options: { name: "body", type: "body", x: 0.8, y: 3.75, w: 11.0, h: 1.3, fontSize: 22,
      color: "CFE3E8", fontFace: FONT, valign: "top", align: "left", margin: 0 }, text: "" } },
  ],
});
pres.defineSlideMaster({
  title: "CONTENU",
  background: { color: COL.white },
  margin: [0.5, 0.6, 0.6, 0.6],
  objects: [
    { placeholder: { options: { name: "title", type: "title", x: 0.6, y: 0.35, w: 12.1, h: 0.85, fontSize: 32, bold: true,
      color: COL.dark, fontFace: FONT, valign: "middle", align: "left", margin: 0 }, text: "" } },
    { text: { text: "ShopPulse · EMSI · Processus Décisionnel Big Data", options: { x: 0.6, y: 7.02, w: 8, h: 0.3,
      fontSize: 10, color: COL.muted, fontFace: FONT, margin: 0 } } },
  ],
  slideNumber: { x: 12.25, y: 7.02, w: 0.5, h: 0.3, fontSize: 10, color: COL.muted, fontFace: FONT, align: "right" },
});

let section = null;
function slide(master, sectionTitle) {
  if (sectionTitle && sectionTitle !== section) {
    pres.addSection({ title: sectionTitle });
    section = sectionTitle;
  }
  return pres.addSlide({ masterName: master, sectionTitle: section });
}
const txt = (s, text, o) => s.addText(typeof text === "string" ? L.fr(text) : text, { fontFace: FONT, color: COL.ink, margin: 0, isTextBox: true, ...o });

// Carte chiffre clé : grand nombre + libellé
function stat(s, x, y, w, h, value, label, color = COL.teal, fill = COL.light, name = "stat") {
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h, fill: { color: fill }, line: { color: fill }, rectRadius: 0.12,
    objectName: `${name}-fond` });
  txt(s, value, { x: x + 0.25, y: y + 0.2, w: w - 0.5, h: h * 0.5, fontSize: 34, bold: true, color, valign: "bottom",
    objectName: `${name}-valeur` });
  txt(s, label, { x: x + 0.25, y: y + 0.2 + h * 0.5, w: w - 0.5, h: h * 0.5 - 0.35, fontSize: 14, color: COL.ink,
    valign: "top", objectName: `${name}-libelle` });
}
// Pastille numérotée (motif visuel du support)
function dot(s, x, y, label, color = COL.teal, d = 0.5) {
  s.addShape(pres.shapes.OVAL, { x, y, w: d, h: d, fill: { color }, line: { color }, objectName: `pastille-${label}` });
  txt(s, String(label), { x, y, w: d, h: d, fontSize: d > 0.45 ? 16 : 12, bold: true, color: COL.white,
    align: "center", valign: "middle" });
}
function bulletList(s, items, o) {
  s.addText(items.map((t, i) => ({ text: L.fr(t), options: { bullet: { indent: 18 }, breakLine: i < items.length - 1,
    paraSpaceAfter: 8 } })), { fontFace: FONT, fontSize: 16, color: COL.ink, valign: "top", margin: 0,
    isTextBox: true, ...o });
}
function image(s, file, x, y, w, h, name, valign = "middle") {
  if (!file || !fs.existsSync(file)) {
    s.addShape(pres.shapes.RECTANGLE, { x, y, w, h, fill: { color: COL.light }, line: { color: COL.line } });
    txt(s, "capture à venir", { x, y, w, h, align: "center", valign: "middle", color: COL.muted, fontSize: 14 });
    return;
  }
  const { width, height } = L.pngSize(file);
  const r = Math.min(w / width, h / height);
  const iw = width * r, ih = height * r;
  s.addImage({ path: file, x: x + (w - iw) / 2, y: valign === "top" ? y : y + (h - ih) / 2, w: iw, h: ih, altText: name, objectName: name });
}
const chartText = { catAxisLabelColor: COL.muted, valAxisLabelColor: COL.muted, catAxisLabelFontFace: FONT,
  valAxisLabelFontFace: FONT, dataLabelFontFace: FONT, legendFontFace: FONT, titleFontFace: FONT,
  catAxisLabelFontSize: 12, valAxisLabelFontSize: 11, dataLabelFontSize: 11, legendFontSize: 12,
  dataLabelColor: COL.ink, valGridLine: { color: "E5EAEE", size: 0.75 }, catGridLine: { style: "none" } };

// ------------------------------------------------------------------ 1. Titre
let s = slide("TITRE", "Ouverture");
s.addText(L.fr("ShopPulse"), { placeholder: "title" });
s.addText(L.fr("Plateforme décisionnelle e-commerce temps réel : prédiction d'achat et paniers abandonnés"),
  { placeholder: "body" });
txt(s, "Hibatallah BAETOUTY · Abdelali SAHIA", { x: 0.8, y: 5.6, w: 8, h: 0.4, fontSize: 18, bold: true, color: COL.white });
txt(s, "EMSI · Processus Décisionnel Big Data · Architecture Kappa", { x: 0.8, y: 6.05, w: 9, h: 0.35, fontSize: 14,
  color: "9FC3CC" });
s.addShape(pres.shapes.OVAL, { x: 10.6, y: 0.7, w: 1.9, h: 1.9, fill: { color: COL.teal }, line: { color: COL.teal } });
s.addShape(pres.shapes.OVAL, { x: 11.75, y: 1.95, w: 0.9, h: 0.9, fill: { color: COL.amber }, line: { color: COL.amber } });
s.addNotes("Présentation du binôme et du sujet : une plateforme de bout en bout, de la capture des clics jusqu'aux relances marketing ciblées.");

// ------------------------------------------------------------------ 2. Problème
s = slide("CONTENU", "Contexte");
s.addText(L.fr("Un panier sur deux est abandonné"), { placeholder: "title" });
txt(s, "Octobre 2019, échantillon REES46 traité par ShopPulse (sessions Gold)", { x: 0.6, y: 1.2, w: 12, h: 0.4,
  fontSize: 16, color: COL.muted });
stat(s, 0.6, 1.9, 3.85, 1.9, L.pct(G.taux_abandon_panier, 1), "des sessions avec panier finissent sans achat", COL.red, COL.paleAmber, "abandon");
stat(s, 4.75, 1.9, 3.85, 1.9, L.millions(G.valeur_paniers_abandonnes, 1), "de paniers abandonnés sur le mois", COL.amber, COL.paleAmber, "valeur");
stat(s, 8.9, 1.9, 3.85, 1.9, L.pct(G.taux_conversion, 1), `de sessions converties sur ${L.int(G.sessions)}`, COL.teal, COL.paleTeal, "conversion");
txt(s, "Ce que veut le métier", { x: 0.6, y: 4.2, w: 6, h: 0.45, fontSize: 20, bold: true, color: COL.dark });
[["1", "Suivre l'activité du site en temps réel"], ["2", "Comprendre conversion et abandon par jour, catégorie, marque"],
  ["3", "Relancer les paniers abandonnés à forte probabilité d'achat"], ["4", "Respecter le consentement et le RGPD"]]
  .forEach(([n, t], i) => {
    const x = 0.6 + (i % 2) * 6.2, y = 4.8 + Math.floor(i / 2) * 0.95;
    dot(s, x, y, n, i === 2 ? COL.amber : COL.teal);
    txt(s, t, { x: x + 0.7, y, w: 5.3, h: 0.5, fontSize: 16, valign: "middle" });
  });
s.addNotes("Les trois chiffres viennent de resultats/chiffres_cles.json. L'abandon se calcule sur les sessions avec au moins un ajout au panier.");

// ------------------------------------------------------------------ 3. Données
s = slide("CONTENU", "Données et architecture");
s.addText(L.fr("Données : REES46, octobre 2019"), { placeholder: "title" });
stat(s, 0.6, 1.4, 3.0, 1.6, L.int(DS.full_month.events), "événements sur le mois", COL.dark, COL.light, "mois");
stat(s, 3.8, 1.4, 3.0, 1.6, L.int(DS.sample.events), `rejoués (1 utilisateur sur ${DS.sample.sample_mod})`, COL.teal, COL.paleTeal, "echantillon");
stat(s, 7.0, 1.4, 2.7, 1.6, L.int(DS.sample.users), "utilisateurs rejoués", COL.teal, COL.paleTeal, "users");
stat(s, 9.9, 1.4, 2.85, 1.6, L.int(DS.full_month.users), "clients synthétiques (Faker)", COL.amber, COL.paleAmber, "clients");
bulletList(s, [
  "Événements view / cart / purchase : produit, catégorie, marque, prix, utilisateur, session",
  "Échantillon par utilisateur (xxhash64 mod 4) : parcours complets conservés, trié par date",
  "Clients fictifs dans PostgreSQL (nom, email, téléphone, consentement 62 %) pour le CDC et le RGPD",
  "Simulateur du site : 2 000 événements/s, commandes, statuts, anomalies injectées (0,05 %) et doublons (0,1 %)",
], { x: 0.6, y: 3.45, w: 6.0, h: 3.3, fontSize: 15 });
s.addChart(pres.charts.BAR, [{ name: "Événements", labels: ["vues", "ajouts au panier", "achats"],
  values: [DS.sample.views, DS.sample.carts, DS.sample.purchases] }], {
  x: 6.9, y: 3.3, w: 5.85, h: 3.45, barDir: "bar", chartColors: [COL.teal], showValue: true, dataLabelPosition: "outEnd", barGapWidthPct: 45,
  showTitle: true, title: `${L.pct(DS.sample.purchases / DS.sample.events, 1)} des événements sont des achats`, titleFontSize: 16, titleColor: COL.dark,
  showLegend: false, valAxisHidden: true, ...chartText, dataLabelFormatCode: "[>=1000000]# ### ##0;[>=1000]# ##0;0", catAxisOrientation: "maxMin", valGridLine: { style: "none" },
  valAxisMinVal: 0, valAxisMaxVal: Math.ceil(DS.sample.views * 1.3 / 1e6) * 1e6,
});
const lien = (text, url) => ({ text, options: { hyperlink: { url }, color: COL.teal } });
txt(s, [{ text: "Source : " }, lien("eCommerce behavior data from multi category store",
  "https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store"),
  { text: L.fr(" (Kaggle), fourni par ") }, lien("REES46", "https://rees46.com/")],
  { x: 0.6, y: 6.65, w: 6.0, h: 0.3, fontSize: 11, color: COL.muted, objectName: "source" });
s.addNotes("On échantillonne par utilisateur et non par ligne pour garder les sessions entières. Les achats sont rares, d'où la pondération du modèle. Aucune donnée personnelle réelle.");

// ------------------------------------------------------------------ 4. Architecture
s = slide("CONTENU", "Données et architecture");
s.addText(L.fr("Architecture Kappa et médaillon Delta Lake"), { placeholder: "title" });
image(s, path.join(L.DOCS, "architecture.png"), 0.6, 1.25, 12.1, 5.65, "schéma d'architecture");
s.addNotes("Une seule chaîne de traitement en flux (spark/transforms.py) sert au temps réel et au rejeu. Kafka garde 30 jours de journal ; Bronze garde le brut 90 jours en Delta.");

// ------------------------------------------------------------------ 5. Ingestion
s = slide("CONTENU", "Volets techniques");
s.addText(L.fr("Ingestion : Kafka et Debezium (CDC)"), { placeholder: "title" });
[[COL.teal, "Clics du site", "Kafka 4 (KRaft) · topic ecom.events", ["3 partitions, clé = session (ordre garanti)", "rétention 30 jours = fenêtre de rejeu", "event_id = empreinte des champs (doublons)"],
  `${L.int(bronzeEvents)}`, "messages reçus en Bronze"],
 [COL.amber, "Base opérationnelle", "PostgreSQL shop -> Debezium 2.7", ["lecture du WAL (pgoutput), 2 tables publiées", "compte debezium : réplication + SELECT", "secret injecté par variable d'environnement"],
  `${L.int(T["bronze.cdc"])}`, "événements CDC (clients, commandes)"]].forEach(([c, t, sub, items, big, lab], i) => {
  const x = 0.6 + i * 6.2;
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y: 1.4, w: 5.9, h: 5.3, fill: { color: COL.light }, line: { color: COL.light }, rectRadius: 0.12 });
  dot(s, x + 0.3, 1.65, i + 1, c);
  txt(s, t, { x: x + 1.0, y: 1.62, w: 4.6, h: 0.55, fontSize: 22, bold: true, color: COL.dark, valign: "middle" });
  txt(s, sub, { x: x + 0.3, y: 2.35, w: 5.3, h: 0.4, fontSize: 15, color: COL.muted });
  bulletList(s, items, { x: x + 0.3, y: 2.9, w: 5.3, h: 1.9, fontSize: 15 });
  txt(s, big, { x: x + 0.3, y: 4.95, w: 5.3, h: 0.8, fontSize: 36, bold: true, color: c });
  txt(s, lab, { x: x + 0.3, y: 5.75, w: 5.3, h: 0.4, fontSize: 14, color: COL.ink });
});
s.addNotes("Le CDC évite toute requête analytique sur la base opérationnelle et propage aussi les suppressions, ce qui sert au droit à l'effacement.");

// ------------------------------------------------------------------ 6. Lakehouse et qualité
s = slide("CONTENU", "Volets techniques");
s.addText(L.fr("Lakehouse et qualité : rien ne se perd, rien ne double"), { placeholder: "title" });
[["Bronze", L.int(T["bronze.events"]), erased ? "messages bruts, après effacement RGPD" : "messages bruts", "C8875A", "F3E4D6"], ["Silver", L.int(S.lignes), "événements conformes", "6B7785", "E8EBEF"],
 ["Gold", L.int(G.sessions), "sessions, fin de flux comprise", "B8860B", "FBEFC4"]].forEach(([n, v, l, c, f], i) => {
  const y = 1.45 + i * 1.25;
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 0.6, y, w: 5.4, h: 1.05, fill: { color: f }, line: { color: f }, rectRadius: 0.1 });
  txt(s, n, { x: 0.85, y, w: 1.6, h: 1.05, fontSize: 22, bold: true, color: c, valign: "middle" });
  txt(s, v, { x: 2.4, y: y + 0.08, w: 3.4, h: 0.55, fontSize: 24, bold: true, color: COL.ink, align: "right" });
  txt(s, l, { x: 2.4, y: y + 0.6, w: 3.4, h: 0.35, fontSize: 13, color: COL.muted, align: "right" });
});
bulletList(s, [
  `${L.int(S.doublons)} doublon en Silver (dédoublonnage sur event_id)`,
  `${qs.micro_batchs_valides ? L.int(qs.micro_batchs_conformes) + " micro-batchs validés par Great Expectations" : "Great Expectations sur chaque micro-batch"} ; checkpoint Airflow ${quality.successful}/${quality.evaluated}`,
  "Exactement-une-fois : txnAppId/txnVersion (Delta) et batch_log (PostgreSQL)",
], { x: 0.6, y: 5.3, w: 5.6, h: 1.6, fontSize: 15 });
const qEntries = Object.entries(q).sort((a, b) => b[1] - a[1]);
s.addChart(pres.charts.BAR, [{ name: "Événements", labels: qEntries.map(([k]) => k.replace(/_/g, " ")), values: qEntries.map(([, v]) => v) }], {
  x: 6.5, y: 1.35, w: 6.2, h: 5.4, barDir: "bar", chartColors: [COL.amber], showValue: true, dataLabelPosition: "outEnd",
  showTitle: true, title: `Quarantaine : ${L.int(qTotal)} rejets, 4 motifs`, titleFontSize: 16, titleColor: COL.dark,
  showLegend: false, valAxisHidden: true, ...chartText, dataLabelFormatCode: "# ##0", catAxisOrientation: "maxMin",
  valAxisMinVal: 0, valGridLine: { style: "none" }, barGapWidthPct: 45,
});
s.addNotes(`Les 4 motifs de rejet correspondent aux 4 anomalies injectées. Les rejets gardent leur charge brute (identifiant masqué) pour analyse.${flush ? ` À l'arrêt du flux, le DAG clôture les ${L.int(flush.sessions_cloturees)} sessions restées ouvertes : l'écart de chiffre d'affaires entre Silver et Gold tombe à ${L.dec(Math.abs(flush.ecart_ca_silver_gold_apres), 0)} $.` : ""}`);

// ------------------------------------------------------------------ 7. Cube et KPI
s = slide("CONTENU", "Volets techniques");
s.addText(L.fr("Cube Spark SQL et indicateurs"), { placeholder: "title" });
s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 0.6, y: 1.4, w: 5.6, h: 5.3, fill: { color: COL.dark }, line: { color: COL.dark }, rectRadius: 0.12 });
txt(s, "GROUP BY CUBE", { x: 0.9, y: 1.6, w: 5, h: 0.5, fontSize: 22, bold: true, color: COL.amber });
txt(s, [
  { text: "SELECT event_date, category, brand,", options: { breakLine: true } },
  { text: "  grouping_id(...) AS grouping_level,", options: { breakLine: true } },
  { text: "  count(*) AS events,", options: { breakLine: true } },
  { text: "  sum(CASE WHEN event_type = 'purchase'", options: { breakLine: true } },
  { text: "      THEN price ELSE 0 END) AS revenue, ...", options: { breakLine: true } },
  { text: "FROM e", options: { breakLine: true } },
  { text: "GROUP BY CUBE(event_date, category, brand)" },
], { x: 0.9, y: 2.25, w: 5.1, h: 2.6, fontSize: 14, fontFace: "Consolas", color: "DDEBEF" });
txt(s, `${L.int(T["gold.cube_sales"])} lignes : jour x catégorie x marque, sous-totaux compris ; 40 marques détaillées, les autres regroupées`,
  { x: 0.9, y: 4.95, w: 5.1, h: 0.95, fontSize: 14, color: COL.white });
txt(s, "Aussi en SQL direct sur Delta : Spark Thrift Server, hive:// dans Superset", { x: 0.9, y: 5.95, w: 5.1, h: 0.6,
  fontSize: 14, color: COL.amber });
const kpis = [["Sessions", L.int(G.sessions)], ["Conversion", L.pct(G.taux_conversion)], ["Abandon de panier", L.pct(G.taux_abandon_panier)],
  ["CA des sessions", L.millions(G.chiffre_affaires)], ["Panier moyen", G.panier_moyen ? L.dec(G.panier_moyen) + " $" : "n.d."],
  ["Durée moyenne", G.duree_moyenne_s ? L.dec(G.duree_moyenne_s, 1) + " s" : "n.d."]];
kpis.forEach(([k, v], i) => {
  const x = 6.6 + (i % 2) * 3.1, y = 1.4 + Math.floor(i / 2) * 1.78;
  stat(s, x, y, 2.95, 1.6, v, k, i === 2 ? COL.red : COL.teal, i === 2 ? COL.paleAmber : COL.light, `kpi${i}`);
});
s.addNotes("Le cube est publié dans PostgreSQL serving, plus rapide pour le tableau de bord ; Superset lit directement le bon niveau grâce à grouping_level. Le serveur Thrift expose les mêmes tables Gold sans copie, jusqu'au détail des sessions.");

// ------------------------------------------------------------------ 8. ML
s = slide("CONTENU", "Volets techniques");
s.addText(L.fr("Machine Learning : qui va acheter ?"), { placeholder: "title" });
bulletList(s, [
  "1 ligne par session : 19 variables numériques + 2 catégorielles",
  "Historique client calculé sur les sessions précédentes uniquement",
  `Split temporel : apprentissage avant le ${L.date(split)}, test après`,
  `Classes déséquilibrées (${L.pct(G.taux_conversion, 1)} d'achats) : pondération`,
  `GBT réglé sur une validation temporelle : profondeur ${ml.gbt_retenu.maxDepth}, ${ml.gbt_retenu.maxIter} arbres`,
  "Champion choisi sur l'AUC-PR, enregistré dans MLflow",
], { x: 0.6, y: 1.45, w: 5.3, h: 3.5, fontSize: 16 });
s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 0.6, y: 5.05, w: 5.3, h: 1.65, fill: { color: COL.paleAmber }, line: { color: COL.paleAmber }, rectRadius: 0.12 });
txt(s, `Seuil ${L.dec(seuil, 2)}`, { x: 0.85, y: 5.15, w: 4.8, h: 0.75, fontSize: 34, bold: true, color: COL.amber });
txt(s, `choisi pour ${L.pct(ml.precision_cible, 0)} de précision : ${L.int(GBT.fp)} faux positifs au seuil 0,5, ${L.int(GBTo.fp)} à ce seuil`, { x: 0.85, y: 5.9, w: 4.8, h: 0.65, fontSize: 14 });
const labels = ["AUC-ROC", "AUC-PR", "Précision", "Rappel"];
// Valeurs x 100 et format "0,"00 : la virgule décimale s'affiche même si PowerPoint est en anglais
const cent = (...v) => v.map((x) => Math.round(x * 10000) / 100);
s.addChart(pres.charts.BAR, [
  { name: "Régression logistique (0,5)", labels, values: cent(LR.auc_roc, LR.auc_pr, LR.precision, LR.recall) },
  { name: "GBT (0,5)", labels, values: cent(GBT.auc_roc, GBT.auc_pr, GBT.precision, GBT.recall) },
  { name: `GBT (${L.dec(seuil, 2)})`, labels, values: cent(GBT.auc_roc, GBT.auc_pr, GBTo.precision, GBTo.recall) },
], { x: 6.3, y: 1.35, w: 6.4, h: 5.4, barDir: "col", barGrouping: "clustered", chartColors: ["9AA5B1", COL.teal, COL.amber],
  showValue: true, dataLabelPosition: "outEnd", dataLabelFormatCode: '"0,"00', valAxisMaxVal: 100, valAxisMinVal: 0,
  valAxisHidden: true, showLegend: true, legendPos: "b", showTitle: true,
  title: `Période de test : ${L.date(split)} - 31/10/2019`, titleFontSize: 16, titleColor: COL.dark, ...chartText, valGridLine: { style: "none" } });
s.addNotes(`GBT : AUC-ROC ${L.dec(GBT.auc_roc, 3)}, AUC-PR ${L.dec(GBT.auc_pr, 3)} (régression logistique : ${L.dec(LR.auc_roc, 3)} et ${L.dec(LR.auc_pr, 3)}). La pondération privilégie le rappel ; au seuil 0,5 la précision n'est que de ${L.dec(GBT.precision, 3)}. Le seuil ${L.dec(seuil, 2)}, choisi sur la validation, donne ${L.dec(GBTo.precision, 3)} de précision et ${L.dec(GBTo.recall, 3)} de rappel sur le test. Il est enregistré avec le modèle et partagé par les deux scorings.`);

// ------------------------------------------------------------------ 9. Relances en direct
s = slide("CONTENU", "Volets techniques");
s.addText(L.fr("Relances en direct, 30 minutes après le dernier clic"), { placeholder: "title" });
[["Relance programmée", "panier en cours, probabilité au-dessus du seuil, client consentant", COL.teal],
 ["Relance envoyée", "30 minutes sans clic ni achat", COL.amber],
 ["Relance annulée", "le client a acheté entre-temps", "6B7785"]].forEach(([t, desc, c], i) => {
  const y = 1.45 + i * 1.05;
  dot(s, 0.6, y + 0.05, i + 1, c);
  txt(s, t, { x: 1.3, y, w: 4.3, h: 0.4, fontSize: 18, bold: true, color: COL.dark });
  txt(s, desc, { x: 1.3, y: y + 0.4, w: 4.3, h: 0.5, fontSize: 14, valign: "top" });
});
txt(s, "Le flux note chaque panier récent avec le modèle champion : même sessionisation que Gold, mêmes variables que l'entraînement, historique connu à cet instant.",
  { x: 0.6, y: 4.65, w: 5.0, h: 1.0, fontSize: 14, color: COL.muted, valign: "top" });
image(s, L.capture("grafana_relances"), 5.9, 1.4, 6.8, 4.2, "relances temps réel dans Grafana");
if (live) {
  [[L.int(live.relances_envoyees), "relances envoyées sur le mois rejoué", COL.amber, COL.paleAmber],
   [L.millions(live.valeur_paniers_relances, 1), "de paniers relancés", COL.teal, COL.paleTeal],
   [L.int(live.relances_communes_batch), `des ${L.int(live.relances_batch)} relances du scoring quotidien retrouvées en direct`, COL.dark, COL.light]]
    .forEach(([v, l, c, f], i) => {
      const x = 0.6 + i * 4.1;
      s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y: 5.8, w: 3.9, h: 1.0, fill: { color: f }, line: { color: f }, rectRadius: 0.1 });
      txt(s, v, { x: x + 0.15, y: 5.8, w: 1.65, h: 1.0, fontSize: 22, bold: true, color: c, valign: "middle" });
      txt(s, l, { x: x + 1.85, y: 5.8, w: 1.95, h: 1.0, fontSize: 13, valign: "middle" });
    });
}
s.addNotes(`Septième requête du flux (ml/live_scoring.py). ${live ? `${L.int(live.sessions_panier_notees)} sessions avec panier notées, ${L.int(live.relances_annulees_par_achat)} relances annulées par un achat. Le direct et le quotidien appliquent la même règle : toutes les relances envoyées sont des paniers abandonnés dans Gold.` : ""} Le scoring quotidien cible ${L.int(rel.relances_ciblees)} relances (panier abandonné, probabilité au-dessus du seuil, consentement).`);

// ------------------------------------------------------------------ 10. MLOps
s = slide("CONTENU", "Volets techniques");
s.addText(L.fr("MLOps : Airflow orchestre, MLflow trace"), { placeholder: "title" });
const tasks = ["fraîcheur du flux", "qualité GX", "effacements RGPD", "fin de flux", "features", "entraînement", "scoring", "cube et KPI", "maintenance", "catalogue"];
tasks.forEach((t, i) => {
  const x = 0.6 + i * 1.22;
  dot(s, x + 0.33, 1.45, i + 1, i === 1 ? COL.amber : COL.teal, 0.5);
  txt(s, t, { x, y: 2.0, w: 1.16, h: 0.6, fontSize: 12, align: "center", valign: "top" });
});
[[0.6, "Airflow : une tâche à la fois, relancée en cas d'échec", "airflow_dag_gantt", "durée des tâches du DAG dans Airflow"],
 [6.85, "MLflow : chaque essai tracé, le meilleur devient « champion »", "mlflow_experience", "essais et versions du modèle dans MLflow"]]
  .forEach(([x, title, capture, name]) => {
    txt(s, title, { x, y: 2.75, w: 5.85, h: 0.4, fontSize: 15, bold: true, color: COL.dark, valign: "middle" });
    image(s, L.capture(capture), x, 3.25, 5.85, 3.5, name, "top");
  });
s.addNotes(`DAG quotidien de 10 tâches séquentielles. Le scoring charge toujours models:/shoppulse_conversion@champion (version ${ml.version}) et le seuil enregistré avec lui. ${D.tests ? `${D.tests.tests} tests pytest` : "Des tests pytest"} et ruff sont lancés par GitHub Actions à chaque envoi de code.`);

// ------------------------------------------------------------------ 11. Restitution
s = slide("CONTENU", "Volets techniques");
s.addText(L.fr("Restitution : Superset pour le métier, Grafana pour le direct"), { placeholder: "title" });
image(s, L.capture("superset_dashboard"), 0.6, 1.3, 6.0, 4.6, "dashboard Superset");
image(s, L.capture("grafana_temps_reel"), 6.75, 1.3, 6.0, 4.6, "supervision Grafana");
txt(s, "15 graphiques : CA, conversion, abandon, panier moyen, cube, entonnoir, relances ; rôle analyste en lecture seule", { x: 0.6, y: 6.05, w: 6.0, h: 0.7, fontSize: 14, color: COL.muted });
txt(s, "Rafraîchi toutes les 10 s : flux, CA, latence, quarantaine, Great Expectations ; Kafka et Spark suivis par Prometheus", { x: 6.75, y: 6.05, w: 6.0, h: 0.7, fontSize: 14, color: COL.muted });
s.addNotes("Les deux outils lisent la base serving avec le compte bi_reader, en lecture seule ; Superset lit aussi la couche Gold par le serveur Thrift. Aucun accès à la base opérationnelle. Le second tableau de bord Grafana suit le débit et le retard de Kafka.");

// ------------------------------------------------------------------ 12. Gouvernance RGPD
s = slide("CONTENU", "Volets techniques");
s.addText(L.fr("Gouvernance et RGPD, démontrés de bout en bout"), { placeholder: "title" });
[["Pseudonymisation", "SHA-256 salé dès Silver"], ["Minimisation", "nom supprimé, email et téléphone masqués"],
 ["Consentement", "relance seulement si accordé"], ["Conservation", "Bronze 90 j, quarantaine et Kafka 30 j"],
 ["Accès", "un compte MinIO par composant, secrets hors Git"], ["OpenMetadata", om ? `${om.actifs} actifs décrits, lignage, ${om.colonnes_personnelles_etiquetees} colonnes étiquetées PII` : "catalogue, lignage, étiquettes PII"]]
  .forEach(([t, d], i) => {
    const x = 0.6 + (i % 2) * 3.4, y = 1.45 + Math.floor(i / 2) * 1.75;
    s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w: 3.2, h: 1.55, fill: { color: COL.light }, line: { color: COL.light }, rectRadius: 0.1 });
    txt(s, t, { x: x + 0.2, y: y + 0.15, w: 2.8, h: 0.45, fontSize: 16, bold: true, color: COL.dark });
    txt(s, d, { x: x + 0.2, y: y + 0.65, w: 2.8, h: 0.8, fontSize: 13, color: COL.ink, valign: "top" });
  });
s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 7.6, y: 1.45, w: 5.1, h: 5.05, fill: { color: COL.dark }, line: { color: COL.dark }, rectRadius: 0.12 });
txt(s, "Droit à l'effacement : preuve", { x: 7.9, y: 1.65, w: 4.6, h: 0.5, fontSize: 18, bold: true, color: COL.white });
txt(s, String(rgpd.total_avant), { x: 7.9, y: 2.35, w: 2.0, h: 1.1, fontSize: 54, bold: true, color: COL.amber, align: "center" });
txt(s, "->", { x: 9.9, y: 2.35, w: 0.9, h: 1.1, fontSize: 40, color: COL.white, align: "center", valign: "middle" });
txt(s, String(rgpd.total_apres), { x: 10.8, y: 2.35, w: 1.6, h: 1.1, fontSize: 54, bold: true, color: COL.teal, align: "center" });
txt(s, `lignes du client ${rgpd.client_demo} dans ${Object.keys(rgpd.avant_effacement).length} emplacements, avant puis après`, { x: 7.9, y: 3.5, w: 4.6, h: 0.7, fontSize: 14, color: "CFE3E8" });
bulletList(s, ["DELETE PostgreSQL, propagé par CDC", "DELETE dans toutes les tables Delta", "VACUUM : plus de time travel possible", "journal d'audit : pseudonyme et nombre de lignes"],
  { x: 7.9, y: 4.3, w: 4.6, h: 2.0, fontSize: 14, color: COL.white });
s.addNotes("rgpd_audit avant, rgpd_erase, rgpd_audit après. Limites : les messages restent dans Kafka jusqu'à la fin de la rétention (30 jours), et la demande garde l'identifiant du client dans PostgreSQL. Les droits MinIO sont mesurés par un script : chaque compte essaie de lire et d'écrire dans chaque couche.");

// ------------------------------------------------------------------ 13. Rejeu Kappa
const v1 = rejeu.v1, v2 = rejeu.v2;
const dpct = (a, b, d = 1) => { const x = (b - a) / a; return (x >= 0 ? "+" : "") + L.pct(x, d); };
s = slide("CONTENU", "Démonstration");
s.addText(L.fr("Rejeu Kappa : changer une règle, recalculer l'historique"), { placeholder: "title" });
txt(s, "Le seuil d'inactivité qui clôt une session passe de 30 à 15 minutes : même code, topic Kafka relu depuis le début.",
  { x: 0.6, y: 1.3, w: 12.1, h: 0.7, fontSize: 16, color: COL.muted });
const head = (t) => ({ text: t, options: { bold: true, color: COL.white, fill: { color: COL.dark }, fontSize: 15 } });
const rows = [
  ["Sessions", L.int(v1.sessions), L.int(v2.sessions), dpct(v1.sessions, v2.sessions)],
  ["Taux de conversion", L.pct(v1.taux_conversion), L.pct(v2.taux_conversion), dpct(v1.taux_conversion, v2.taux_conversion)],
  ["Taux d'abandon de panier", L.pct(v1.taux_abandon_panier), L.pct(v2.taux_abandon_panier), dpct(v1.taux_abandon_panier, v2.taux_abandon_panier)],
  ["Durée moyenne", L.dec(v1.duree_moyenne_s, 1) + " s", L.dec(v2.duree_moyenne_s, 1) + " s", dpct(v1.duree_moyenne_s, v2.duree_moyenne_s)],
  ["Chiffre d'affaires", L.millions(v1.chiffre_affaires, 3), L.millions(v2.chiffre_affaires, 3), dpct(v1.chiffre_affaires, v2.chiffre_affaires, 2)],
];
s.addTable([[head("Indicateur"), head("v1 (30 min)"), head("v2 (15 min)"), head("Écart")],
  ...rows.map((r, i) => r.map((c, j) => ({ text: c, options: { fontSize: 15, color: COL.ink, align: j ? "right" : "left",
    fill: { color: i % 2 ? COL.white : COL.light }, bold: j === 3 } })))],
{ x: 0.6, y: 2.2, w: 8.0, colW: [3.2, 1.6, 1.6, 1.6], rowH: 0.55, fontFace: FONT, border: { type: "solid", pt: 0.5, color: COL.line }, margin: 0.08 });
s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 9.0, y: 2.2, w: 3.7, h: 3.3, fill: { color: COL.paleTeal }, line: { color: COL.paleTeal }, rectRadius: 0.12 });
txt(s, "Lecture", { x: 9.25, y: 2.4, w: 3.2, h: 0.45, fontSize: 18, bold: true, color: COL.dark });
txt(s, "Plus de sessions, plus courtes ; conversion un peu plus basse ; CA inchangé : aucun achat perdu. Une seule base de code pour comparer deux définitions sur tout l'historique.",
  { x: 9.25, y: 2.9, w: 3.2, h: 2.5, fontSize: 16, valign: "top" });
txt(s, `Période commune jusqu'au ${L.dateTime(rejeu.periode_jusqu_a)}`, { x: 0.6, y: 5.65, w: 8, h: 0.4, fontSize: 13, color: COL.muted });
s.addNotes("compare_versions restreint les deux versions à la même période de temps simulé pour une comparaison juste. En direct : ajouter --essai au rejeu, tout le journal est relu mais rien n'est écrit ; le retard qui se résorbe est visible dans Grafana.");

// ------------------------------------------------------------------ 14. Démo
s = slide("CONTENU", "Démonstration");
s.addText(L.fr("Démonstration en direct"), { placeholder: "title" });
const demo = [["Flux en direct", "le site simulé continue en novembre ; Grafana : flux, CA, quarantaine, Great Expectations"], ["Kafka et CDC", "un message dans kafka-ui, une commande capturée par Debezium"],
  ["Lakehouse", "MinIO : bronze / silver / gold, historique d'une table Delta"], ["Relances en direct", "un panier noté par le modèle : relance programmée, puis envoyée"],
  ["Airflow et MLflow", "DAG vert, comparaison LR / GBT, alias champion"], ["Superset", "pilotage : cube, conversion, abandon, relances"],
  ["Rejeu Kappa", "relecture du journal en direct, puis comparaison v1 / v2"], ["RGPD et catalogue", "audit, effacement, nouvel audit : plus aucune ligne ; lignage OpenMetadata"]];
demo.forEach(([t, desc], i) => {
  const x = 0.6 + Math.floor(i / 4) * 6.2, y = 1.5 + (i % 4) * 1.3;
  dot(s, x, y + 0.05, i + 1, COL.teal);
  txt(s, t, { x: x + 0.7, y, w: 5.2, h: 0.45, fontSize: 18, bold: true, color: COL.dark });
  txt(s, desc, { x: x + 0.7, y: y + 0.45, w: 5.2, h: 0.6, fontSize: 14, color: COL.ink, valign: "top" });
});
s.addNotes("Garder le mois complet : ne pas lancer reset_demo, qui efface le lakehouse. Flux en direct : docker compose --profile replay run --rm producer python -m generator.replay_events --suite. Le rejeu Kappa se montre à blanc (--essai, environ 5 minutes) ; les résultats v1 / v2 sont déjà calculés. Pour le RGPD, choisir un autre client que celui du rapport, déjà effacé.");

// ------------------------------------------------------------------ 15. Bilan, limites et perspectives
s = slide("CONTENU", "Conclusion");
s.addText(L.fr("Bilan : une plateforme complète, une seule logique"), { placeholder: "title" });
[[L.int(bronzeEvents), "messages ingérés", COL.dark, COL.light], [`${L.int(S.doublons)} doublon`, "en Silver", COL.teal, COL.paleTeal],
 [L.dec(GBT.auc_pr, 3), "AUC-PR du GBT sur le test", COL.teal, COL.paleTeal], [`${rgpd.total_avant} -> ${rgpd.total_apres}`, "lignes après effacement RGPD", COL.amber, COL.paleAmber]]
  .forEach(([v, l, c, f], i) => {
    const x = 0.6 + i * 3.06;
    s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y: 1.35, w: 2.9, h: 1.25, fill: { color: f }, line: { color: f }, rectRadius: 0.1 });
    txt(s, v, { x: x + 0.2, y: 1.42, w: 2.5, h: 0.65, fontSize: 26, bold: true, color: c, valign: "middle" });
    txt(s, l, { x: x + 0.2, y: 2.05, w: 2.5, h: 0.4, fontSize: 13 });
  });
s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 0.6, y: 2.85, w: 5.95, h: 3.35, fill: { color: COL.paleAmber }, line: { color: COL.paleAmber }, rectRadius: 0.12 });
txt(s, "Limites", { x: 0.9, y: 3.0, w: 5.3, h: 0.45, fontSize: 20, bold: true, color: COL.red });
bulletList(s, ["Un mois, un utilisateur sur 4, clients synthétiques", "Modèle appris sur des sessions terminées",
  "Effet des relances sur les ventes non mesuré", "Un seul nœud Spark, un seul broker Kafka", "Messages dans Kafka jusqu'à 30 jours après un effacement"],
{ x: 0.9, y: 3.5, w: 5.4, h: 2.6, fontSize: 15 });
s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 6.75, y: 2.85, w: 5.95, h: 3.35, fill: { color: COL.paleTeal }, line: { color: COL.paleTeal }, rectRadius: 0.12 });
txt(s, "Perspectives", { x: 7.05, y: 3.0, w: 5.3, h: 0.45, fontSize: 20, bold: true, color: COL.teal });
bulletList(s, ["Envoyer les relances et mesurer leur effet (test A/B)", "Apprendre aussi sur des sessions en cours, suivre la dérive",
  "Cluster Spark, 3 brokers Kafka, échanges chiffrés", "Rejeu plus long : stockage hiérarchisé de Kafka"],
{ x: 7.05, y: 3.5, w: 5.4, h: 2.6, fontSize: 15 });
txt(s, "Merci. Vos questions ?", { x: 0.6, y: 6.38, w: 12.1, h: 0.5, fontSize: 22, bold: true, color: COL.dark });
s.addNotes("Récapituler : ingestion flux + CDC, lakehouse contrôlé, cube, ML, relances en direct, MLOps, restitution, RGPD ; Kappa vérifié par le rejeu. Les limites sont mesurées et documentées dans le rapport.");

// ------------------------------------------------------------------ écriture + correctif XML des graphiques
const out = path.join(L.OUT, "Soutenance_ShopPulse.pptx");
pres.writeFile({ fileName: out }).then(async () => {
  // pptxgenjs écrit <c:crossesAt val="autoZero"/> (invalide) : PowerPoint proposerait de réparer le fichier
  const JSZip = require(require.resolve("jszip", { paths: [require.resolve("pptxgenjs")] }));
  const zip = await JSZip.loadAsync(fs.readFileSync(out));
  for (const name of Object.keys(zip.files).filter((n) => /^ppt\/charts\/chart\d+\.xml$/.test(n))) {
    const xml = await zip.file(name).async("string");
    zip.file(name, xml.replace(/<c:crossesAt val="autoZero"\/>/g, '<c:crosses val="autoZero"/>'));
  }
  // archive sans entrées de dossier (certains services de co-édition refusent ces fichiers)
  const clean = new JSZip();
  for (const [name, f] of Object.entries(zip.files)) {
    if (!f.dir) clean.file(name, await f.async("nodebuffer"), { createFolders: false });
  }
  fs.writeFileSync(out, await clean.generateAsync({ type: "nodebuffer", compression: "DEFLATE" }));
  console.log("écrit :", out);
});
