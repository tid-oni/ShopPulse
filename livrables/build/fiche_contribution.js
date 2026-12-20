// Fiche de contribution individuelle (docx) : une page par membre du binôme + travail commun.
// Usage : node livrables/build/fiche_contribution.js   -> livrables/Fiche_contribution_ShopPulse.docx
const fs = require("fs");
const path = require("path");
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, WidthType, AlignmentType, ShadingType,
  BorderStyle, LevelFormat, HeadingLevel, Footer, TabStopType,
} = require("docx");
const L = require("./lib");

const D = L.loadData();
const { C, ml, rgpd, quality } = D;
const G = C.gold_sessions, T = C.tables, S = C.silver_events;
const q = C.quarantaine_par_motif || {};
const qTotal = Object.values(q).reduce((a, b) => a + b, 0);
const rel = C.relances || {};
const GBT = ml.models.gbt;
const om = D.openmetadata, flush = D.flush, live = D.live;

const FONT = "Calibri", INK = "1F2933", ACCENT = "1F4E79", MUTED = "52606D", W = 9026;
const border = { style: BorderStyle.SINGLE, size: 4, color: "BCCCDC" };
const borders = { top: border, bottom: border, left: border, right: border };

function runs(text, base = {}) {
  const out = [];
  const re = /(\*\*[^*]+\*\*|`[^`]+`)/g;
  let last = 0, m;
  while ((m = re.exec(text))) {
    if (m.index > last) out.push(new TextRun({ text: L.fr(text.slice(last, m.index)), ...base }));
    const t = m[0];
    if (t.startsWith("**")) out.push(...runs(t.slice(2, -2), { bold: true, ...base }));
    else out.push(new TextRun({ text: t.slice(1, -1), font: "Consolas", size: 18, ...base }));
    last = m.index + t.length;
  }
  if (last < text.length) out.push(new TextRun({ text: L.fr(text.slice(last)), ...base }));
  return out;
}
const P = (t, o = {}) => new Paragraph({ children: runs(t), spacing: { after: 100, line: 264 }, ...o });
const H = (t, o = {}) => new Paragraph({ heading: HeadingLevel.HEADING_2, children: [new TextRun(L.fr(t))], ...o });
const bullets = (items) => items.map((t) => new Paragraph({ children: runs(t), numbering: { reference: "puces", level: 0 },
  spacing: { after: 40, line: 252 } }));
function table(headers, rows, widths) {
  const tot = widths.reduce((a, b) => a + b, 0);
  const w = widths.map((x) => Math.floor((x * W) / tot));
  w[w.length - 1] += W - w.reduce((a, b) => a + b, 0);
  const cell = (t, i, head) => new TableCell({ width: { size: w[i], type: WidthType.DXA }, borders,
    margins: { top: 50, bottom: 50, left: 90, right: 90 },
    shading: { type: ShadingType.CLEAR, color: "auto", fill: head ? "DCE6F0" : "FFFFFF" },
    children: [new Paragraph({ spacing: { after: 0, line: 252 }, children: runs(String(t), { size: 19, bold: head || undefined }) })] });
  return new Table({ width: { size: W, type: WidthType.DXA }, columnWidths: w,
    rows: [new TableRow({ tableHeader: true, children: headers.map((h, i) => cell(h, i, true)) }),
      ...rows.map((r) => new TableRow({ children: r.map((c, i) => cell(c, i, false)) }))] });
}
function identity(name, role, newPage = false) {
  return [
    new Paragraph({ pageBreakBefore: newPage, spacing: { after: 40 }, children: [new TextRun({ text: "Fiche de contribution individuelle", size: 22, color: MUTED })] }),
    new Paragraph({ spacing: { after: 40 }, children: [new TextRun({ text: name, size: 40, bold: true, color: ACCENT })] }),
    new Paragraph({ spacing: { after: 200 }, children: [new TextRun({ text: `Projet ShopPulse · EMSI, Processus Décisionnel Big Data · ${role}`, size: 21, color: INK })] }),
  ];
}
function signature(name) {
  return [
    new Paragraph({ spacing: { before: 300, after: 60 }, children: [new TextRun({ text: "Je certifie l'exactitude de cette fiche.", italics: true, size: 20 })] }),
    new Paragraph({ tabStops: [{ type: TabStopType.LEFT, position: 4800 }], spacing: { after: 400 },
      children: [new TextRun({ text: `${name}, le ____ / ____ / ________`, size: 20 }), new TextRun({ text: "\tSignature :", size: 20 })] }),
  ];
}

const COMMUN = [
  "architecture Kappa, médaillon et règles métier (conversion, abandon de panier) ;",
  "pile Docker Compose et procédure de relance complète ;",
  "préparation des données (échantillonnage par utilisateur, clients synthétiques) ;",
  "relances en temps réel : scoring dans le flux et panneau Grafana ;",
  "démonstration du rejeu Kappa et comparaison des logiques v1 / v2 ;",
  "tests automatisés (pytest) et intégration continue (GitHub Actions) ;",
  "rapport technique et support de soutenance.",
];
const body = [];

// ------------------------------------------------------------------ Hibatallah
body.push(
  ...identity("Hibatallah BAETOUTY", "responsable ingestion, lakehouse, qualité et restitution"),
  H("Volets sous ma responsabilité"),
  table(["Volet", "Réalisations", "Fichiers principaux"], [
    ["Ingestion", "Topic Kafka et sa rétention (fenêtre de rejeu), simulateur du site (rejeu chronologique, commandes, anomalies et doublons injectés), connecteur Debezium (publication, slot, compte de réplication, secret par variable d'environnement)",
      "`generator/replay_events.py`, `infra/connect/`, services Kafka et Connect de `docker-compose.yml`"],
    ["Lakehouse", "Pipeline Structured Streaming Bronze -> Silver -> Gold, MERGE du CDC, masquage des PII, sessionisation (fenêtre de session, watermark), exactement-une-fois (`txnAppId`/`txnVersion`, `batch_log`), clôture des sessions ouvertes en fin de flux",
      "`spark/pipeline.py`, `spark/transforms.py`, `spark/jobs/close_open_sessions.py`"],
    ["Qualité", "Règles de rejet et quarantaine avec motif, suite Great Expectations par micro-batch et checkpoint d'entrée Silver avec Data Docs servies par nginx, porte qualité du DAG",
      "`quality/checks.py`, `spark/jobs/quality_gate.py`, `infra/nginx/`"],
    ["Restitution", "Tableau de bord Superset créé par API (15 graphiques), script de vérification et rôle analyste en lecture seule ; tableaux de bord Grafana (flux, relances, Kafka) et mesures Prometheus",
      "`infra/superset/`, `infra/grafana/`, `infra/prometheus/`"],
  ], [16, 54, 30]),
  H("Résultats obtenus sur mes volets"),
  ...bullets([
    `${L.int(C.bronze_events ? C.bronze_events.recus : T["bronze.events"])} messages de clics ingérés en Bronze et ${L.int(T["bronze.cdc"])} événements CDC ;`,
    `${L.int(S.lignes)} événements conformes en Silver, ${L.int(S.doublons)} doublon, ${L.int(qTotal)} anomalies en quarantaine avec leur motif ;`,
    `checkpoint Great Expectations : ${quality.successful}/${quality.evaluated} attentes respectées ;`,
    ...(flush ? [`${L.int(flush.sessions_cloturees)} sessions de fin de flux clôturées : écart de chiffre d'affaires Silver / Gold ramené à ${L.dec(Math.abs(flush.ecart_ca_silver_gold_apres), 0)} $ ;`] : []),
    `${L.int(G.sessions)} sessions Gold (conversion ${L.pct(G.taux_conversion)}, abandon de panier ${L.pct(G.taux_abandon_panier)}) ;`,
    "tableau de bord Superset et supervision Grafana reproductibles par script.",
  ]),
  H("Participation au travail commun"),
  P("Volets construits à deux, sans responsable unique :"),
  ...bullets(COMMUN),
  ...signature("Hibatallah BAETOUTY"),
);

// ------------------------------------------------------------------ Abdelali
body.push(
  ...identity("Abdelali SAHIA", "responsable cube, Machine Learning, MLOps et gouvernance", true),
  H("Volets sous ma responsabilité"),
  table(["Volet", "Réalisations", "Fichiers principaux"], [
    ["Cube", "Cube OLAP `GROUP BY CUBE` (jour x catégorie x marque), indicateurs quotidiens et horaires, top produits, publication vers la base de service, accès SQL direct par Spark Thrift Server",
      "`spark/jobs/build_cube.py`, `spark/jobs/thrift_server.py`"],
    ["Machine Learning", "Feature engineering sans fuite (historique client sur les sessions précédentes), split temporel, pondération des classes, régression logistique contre GBT, réglage sur validation temporelle, seuil choisi pour une précision cible, ciblage des relances avec consentement",
      "`ml/features.py`, `ml/train.py`, `ml/threshold.py`, `ml/score.py`"],
    ["MLOps", "DAG Airflow de 10 tâches (contrôle de fraîcheur, porte qualité, RGPD, fin de flux, ML, cube, maintenance, catalogue), suivi MLflow, registre, alias `champion` et seuil associé",
      "`airflow/dags/shoppulse_dag.py`, services Airflow et MLflow"],
    ["Gouvernance", "Pseudonymisation, droit à l'effacement de bout en bout avec VACUUM et journal d'audit, audit avant / après, rétention et maintenance Delta, catalogue OpenMetadata (lignage, étiquettes PII), un compte MinIO par composant",
      "`governance/`, `infra/openmetadata/`, `infra/minio/`"],
  ], [16, 54, 30]),
  H("Résultats obtenus sur mes volets"),
  ...bullets([
    `cube de ${L.int(T["gold.cube_sales"])} lignes et KPI quotidiens publiés pour Superset ;`,
    `modèle GBT champion : AUC-ROC ${L.dec(GBT.auc_roc, 3)}, AUC-PR ${L.dec(GBT.auc_pr, 3)} sur une période de test jamais vue, précision de ${L.pct(GBT.seuil_optimise_metrics.precision, 1)} au seuil retenu ;`,
    `${L.int(rel.relances_ciblees)} relances ciblées, uniquement auprès de clients consentants ;`,
    `effacement RGPD prouvé : ${L.int(rgpd.total_avant)} lignes du client de démonstration avant, ${L.int(rgpd.total_apres)} après ;`,
    om ? `catalogue OpenMetadata : ${om.actifs} actifs, ${om.liens_de_lignage} liens de lignage, ${om.colonnes_personnelles_etiquetees} colonnes étiquetées PII.`
      : `catalogue de ${D.catalogue.length} tables (responsable, lignage, classification PII).`,
  ]),
  H("Participation au travail commun"),
  P("Volets construits à deux, sans responsable unique :"),
  ...bullets(COMMUN),
  ...signature("Abdelali SAHIA"),
);

// ------------------------------------------------------------------ Synthèse
body.push(
  new Paragraph({ pageBreakBefore: true, spacing: { after: 200 }, children: [new TextRun({ text: "Synthèse de la répartition", size: 32, bold: true, color: ACCENT })] }),
  P("Le projet a été construit en binôme sur l'ensemble de la chaîne. Chaque volet a une personne responsable, qui en a conduit la conception et en répond lors de la soutenance ; les volets transverses ont été réalisés à deux."),
  table(["Volet", "Responsable", "Livrables"], [
    ["Ingestion (Kafka, Debezium)", "H. BAETOUTY", "simulateur du site, topic Kafka, connecteur CDC"],
    ["Lakehouse Bronze / Silver / Gold", "H. BAETOUTY", "pipeline streaming, exactement-une-fois, sessionisation, fin de flux"],
    ["Qualité (Great Expectations)", "H. BAETOUTY", "règles de rejet, quarantaine, attentes GX, Data Docs"],
    ["Superset, Grafana, Prometheus", "H. BAETOUTY", "tableau de bord métier, rôle analyste, supervision du flux et de Kafka"],
    ["Cube Spark SQL et KPI", "A. SAHIA", "cube OLAP, KPI, publication vers serving, Thrift Server"],
    ["Machine Learning", "A. SAHIA", "features, réglage et seuil, LR vs GBT, scoring, relances"],
    ["Airflow et MLflow", "A. SAHIA", "DAG de 10 tâches, suivi et registre MLflow"],
    ["Gouvernance et RGPD", "A. SAHIA", "effacement prouvé, rétention, OpenMetadata, comptes MinIO"],
    ["Architecture, Docker, données, relances en direct, rejeu Kappa, tests, rapport, soutenance", "commun", "travail réalisé à deux"],
  ], [34, 20, 46]),
);

const doc = new Document({
  creator: "Hibatallah BAETOUTY, Abdelali SAHIA", lastModifiedBy: "Hibatallah BAETOUTY, Abdelali SAHIA",
  title: "ShopPulse - Fiche de contribution individuelle",
  styles: {
    default: { document: { run: { font: FONT, size: 21, color: INK } } },
    paragraphStyles: [
      { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 25, bold: true, color: ACCENT },
        paragraph: { spacing: { before: 220, after: 100 }, keepNext: true, outlineLevel: 1 } },
    ],
  },
  numbering: { config: [{ reference: "puces", levels: [{ level: 0, format: LevelFormat.BULLET, text: "•",
    alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 500, hanging: 260 } } } }] }] },
  sections: [{
    properties: { page: { size: { width: 11906, height: 16838 }, margin: { top: 1200, bottom: 1200, left: 1440, right: 1440 } } },
    footers: { default: new Footer({ children: [new Paragraph({ children: [new TextRun({
      text: "ShopPulse · fiche de contribution · chiffres issus de resultats/chiffres_cles.json", size: 16, color: MUTED })] })] }) },
    children: body,
  }],
});

const out = path.join(L.OUT, "Fiche_contribution_ShopPulse.docx");
Packer.toBuffer(doc).then((b) => { fs.writeFileSync(out, b); console.log("écrit :", out); });
