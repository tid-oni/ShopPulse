// Rapport technique ShopPulse (docx) généré à partir de resultats/*.json.
// Usage : node livrables/build/rapport.js   -> livrables/Rapport_ShopPulse.docx
const fs = require("fs");
const path = require("path");
const {
  Document, Packer, Paragraph, TextRun, HeadingLevel, Table, TableRow, TableCell, WidthType, ImageRun,
  AlignmentType, ExternalHyperlink, Header, Footer, PageNumber, TableOfContents, ShadingType, BorderStyle, LevelFormat,
  TabStopType,
} = require("docx");
const L = require("./lib");

const D = L.loadData();
const { C, ml, rejeu, rgpd, quality } = D;
const S = C.silver_events, G = C.gold_sessions, T = C.tables, DS = C.dataset;
const LR = ml.models.logistic_regression, GBT = ml.models.gbt;

const FONT = "Calibri", MONO = "Consolas";
const INK = "1F2933", ACCENT = "1F4E79", MUTED = "52606D";
const CONTENT_W = 9026; // A4, marges 2,54 cm

// ------------------------------------------------------------------ helpers
function runs(text, base = {}) {
  // **gras**, `code` et [lien](https://...) dans une même chaîne
  const out = [];
  const re = /(\*\*[^*]+\*\*|`[^`]+`|\[[^\]]+\]\(https:[^)]+\))/g;
  let last = 0, m;
  while ((m = re.exec(text))) {
    if (m.index > last) out.push(new TextRun({ text: L.fr(text.slice(last, m.index)), ...base }));
    const t = m[0];
    if (t.startsWith("**")) out.push(...runs(t.slice(2, -2), { ...base, bold: true })); // `code` permis dans le **gras**
    else if (t.startsWith("[")) {
      const [label, link] = t.slice(1, -1).split("](");
      out.push(new ExternalHyperlink({ link, children: [new TextRun({ text: L.fr(label), style: "Hyperlink", ...base })] }));
    }
    else out.push(new TextRun({ text: t.slice(1, -1), font: MONO, size: 19, ...base }));
    last = m.index + t.length;
  }
  if (last < text.length) out.push(new TextRun({ text: L.fr(text.slice(last)), ...base }));
  return out;
}
const PLAIN = new WeakSet(); // paragraphes de texte courant : reçoivent un espace après un tableau
const P = (text, opts = {}) => {
  const p = new Paragraph({ children: runs(text), spacing: { after: 120, line: 276 }, alignment: AlignmentType.JUSTIFIED, ...opts });
  PLAIN.add(p);
  return p;
};
const spacer = () => new Paragraph({ children: [], spacing: { before: 0, after: 0, line: 160, lineRule: "exact" } });
const withTableSpacing = (nodes) => nodes.flatMap((n, i) => (i > 0 && nodes[i - 1] instanceof Table && PLAIN.has(n) ? [spacer(), n] : [n]));
const H1 = (t, br = false) => new Paragraph({ heading: HeadingLevel.HEADING_1, children: [new TextRun(L.fr(t))], pageBreakBefore: br });
const H1c = (t) => new Paragraph({ heading: HeadingLevel.HEADING_1, children: [new TextRun(L.fr(t))] });
const H2 = (t) => new Paragraph({ heading: HeadingLevel.HEADING_2, children: [new TextRun(L.fr(t))] });
const bullets = (items) => items.map((t) => new Paragraph({ children: runs(t), numbering: { reference: "puces", level: 0 },
  spacing: { after: 60, line: 264 } }));
const code = (lines) => lines.map((l, i) => new Paragraph({
  children: [new TextRun({ text: l, font: MONO, size: 17, color: "243B53" })],
  shading: { type: ShadingType.CLEAR, color: "auto", fill: "F0F4F8" },
  spacing: { after: i === lines.length - 1 ? 160 : 0, line: 240 }, indent: { left: 120, right: 120 } }));

const border = { style: BorderStyle.SINGLE, size: 4, color: "BCCCDC" };
const borders = { top: border, bottom: border, left: border, right: border };
function table(headers, rows, widths, opts = {}) {
  const total = widths.reduce((a, b) => a + b, 0);
  const scale = CONTENT_W / total;
  const w = widths.map((x) => Math.floor(x * scale));
  w[w.length - 1] += CONTENT_W - w.reduce((a, b) => a + b, 0);
  const align = opts.align || headers.map((_, i) => (i === 0 ? AlignmentType.LEFT : AlignmentType.LEFT));
  const keep = !opts.split && rows.length <= 14;  // un petit tableau ne se coupe pas entre deux pages
  const cell = (text, i, head, shade, last) => new TableCell({
    width: { size: w[i], type: WidthType.DXA }, borders,
    shading: { type: ShadingType.CLEAR, color: "auto", fill: head ? "DCE6F0" : shade ? "F7F9FB" : "FFFFFF" },
    margins: { top: 50, bottom: 50, left: 90, right: 90 },
    children: [new Paragraph({ alignment: head ? AlignmentType.LEFT : align[i], spacing: { after: 0, line: 252 },
      keepNext: head || (keep && !last), children: runs(String(text), { size: 19, bold: head || undefined, color: INK }) })],
  });
  return new Table({
    width: { size: CONTENT_W, type: WidthType.DXA }, columnWidths: w,
    rows: [new TableRow({ tableHeader: true, cantSplit: true, children: headers.map((h, i) => cell(h, i, true)) }),
      ...rows.map((r, k) => new TableRow({ cantSplit: true,
        children: r.map((c, i) => cell(c, i, false, k % 2 === 1, k === rows.length - 1)) }))],
  });
}
const R = AlignmentType.RIGHT;
let figNo = 0, tabNo = 0;
const caption = (t, kind = "Figure") => new Paragraph({ alignment: AlignmentType.CENTER, spacing: { before: 60, after: 200 },
  children: [new TextRun({ text: L.fr(`${kind} ${kind === "Figure" ? ++figNo : ++tabNo} : ${t}`), italics: true, size: 18, color: MUTED })] });
function figure(file, legend, widthPx = 600, withCaption = true) {
  if (!file || !fs.existsSync(file)) {
    return [P(`(capture « ${legend} » non disponible)`)];
  }
  const { width, height } = L.pngSize(file);
  const h = Math.round((widthPx * height) / width);
  return [new Paragraph({ alignment: AlignmentType.CENTER, spacing: { before: 120, after: 0 }, keepNext: true,
    children: [new ImageRun({ type: "png", data: fs.readFileSync(file), transformation: { width: widthPx, height: h },
      altText: { title: legend, description: legend, name: path.basename(file) } })] }),
    ...(withCaption ? [caption(legend)] : [])];
}
function figurePair(a, b, legend, widthPx = 296) {
  if (!a || !b) return [P(`(captures « ${legend} » non disponibles)`)];
  const img = (file) => {
    const { width, height } = L.pngSize(file);
    return new ImageRun({ type: "png", data: fs.readFileSync(file), transformation: { width: widthPx, height: Math.round((widthPx * height) / width) },
      altText: { title: legend, description: legend, name: path.basename(file) } });
  };
  return [new Paragraph({ alignment: AlignmentType.CENTER, spacing: { before: 120, after: 0 }, keepNext: true,
    children: [img(a), new TextRun(" "), img(b)] }), caption(legend)];
}
function figureStack(files, legend) { // plusieurs images, l'une sous l'autre, une seule légende : [[fichier, largeur], ...]
  const ok = files.filter(([f]) => f);
  if (!ok.length) return figure(null, legend);
  return [...ok.flatMap(([f, w]) => figure(f, legend, w, false)), caption(legend)];
}
const tableTitle = (t) => new Paragraph({ keepNext: true, spacing: { before: 160, after: 80 },
  children: [new TextRun({ text: L.fr(`Tableau ${++tabNo} : ${t}`), italics: true, size: 18, color: MUTED })] });

// ------------------------------------------------------------------ chiffres dérivés
const q = C.quarantaine_par_motif || {};
const qTotal = Object.values(q).reduce((a, b) => a + b, 0);
const bronzeEvents = C.bronze_events ? C.bronze_events.recus : T["bronze.events"]; // reçus, avant effacement RGPD
const injected = bronzeEvents - DS.sample.events; // doublons d'envoi injectés par le simulateur
const B = C.bronze_events || null;
const dupSource = B ? B.doublons - injected : null; // lignes strictement identiques déjà présentes dans REES46
const qs = C.qualite_streaming || {};
const rel = C.relances || {};
const gbtImp = (D.importances && D.importances.length) ? D.importances : [];
const split = (ml.split || "").replace("temporel<", "");
const v1 = rejeu.v1, v2 = rejeu.v2;
const delta = (a, b) => ((b - a) / a);
const signed = (x, d = 1) => (x >= 0 ? "+" : "") + L.pct(x, d);
const rgpdRows = Object.keys(rgpd.avant_effacement || {});
const live = D.live, flush = D.flush, om = D.openmetadata, droits = D.droits;
const seuil = ml.seuil_decision, GBTo = GBT.seuil_optimise_metrics;
const essais = (ml.recherche_hyperparametres || []).filter((e) => e.modele === "gbt");
const today = new Date().toLocaleDateString("fr-FR", { day: "2-digit", month: "2-digit", year: "numeric" });

// ------------------------------------------------------------------ contenu
const body = [];

// Page de garde
body.push(
  new Paragraph({ spacing: { before: 1600, after: 120 }, children: [new TextRun({ text: "EMSI · Processus Décisionnel Big Data", size: 24, color: MUTED })] }),
  new Paragraph({ spacing: { after: 120 }, children: [new TextRun({ text: "ShopPulse", size: 72, bold: true, color: ACCENT })] }),
  new Paragraph({ spacing: { after: 480 }, children: [new TextRun({ text: "Plateforme décisionnelle e-commerce temps réel : prédiction d'achat et détection des paniers abandonnés", size: 32, color: INK })] }),
  new Paragraph({ spacing: { after: 80 }, children: [new TextRun({ text: "Rapport technique", size: 28, bold: true })] }),
  new Paragraph({ spacing: { after: 600 }, children: [new TextRun({ text: "Architecture Kappa · Kafka · Debezium · Spark · Delta Lake · Great Expectations · MLlib · Airflow · MLflow · Superset · Grafana · OpenMetadata", size: 22, color: MUTED })] }),
  ...figure(path.join(L.DOCS, "architecture.png"), "Vue d'ensemble de la plateforme", 600, false),
  new Paragraph({ spacing: { before: 600, after: 60 }, children: [new TextRun({ text: "Réalisé par", size: 22, color: MUTED })] }),
  new Paragraph({ spacing: { after: 40 }, children: [new TextRun({ text: "Hibatallah BAETOUTY", size: 26, bold: true })] }),
  new Paragraph({ spacing: { after: 300 }, children: [new TextRun({ text: "Abdelali SAHIA", size: 26, bold: true })] }),
  new Paragraph({ children: [new TextRun({ text: `Chiffres relevés le ${L.date(C.genere_le || "")} (fichier resultats/chiffres_cles.json) · document généré le ${today}`, size: 18, color: MUTED })] }),
);

// Sommaire
body.push(
  new Paragraph({ pageBreakBefore: true, spacing: { after: 200 }, children: [new TextRun({ text: "Sommaire", size: 32, bold: true, color: ACCENT })] }),
  new TableOfContents("Sommaire", { hyperlink: true, headingStyleRange: "1-1" }),
);

// 1. Introduction
body.push(
  H1("1. Introduction et problématique métier", true),
  P(`Un site e-commerce perd une part importante de son chiffre d'affaires dans des paniers que le client remplit puis abandonne. Sur le mois d'octobre 2019 du jeu de données REES46, **${L.pct(G.taux_abandon_panier, 1)} des sessions avec au moins un ajout au panier se terminent sans achat**, pour une valeur de **${L.millions(G.valeur_paniers_abandonnes)}** sur l'échantillon traité. Le service marketing veut deux choses : suivre l'activité du site en temps réel et relancer, au bon moment, les paniers abandonnés qui avaient une forte probabilité d'aboutir.`),
  P("ShopPulse répond à ce besoin avec une plateforme décisionnelle de bout en bout, de la capture des clics jusqu'au tableau de bord :"),
  ...bullets([
    "**ingestion en flux** des clics du site (Kafka) et des changements de la base opérationnelle (Debezium, CDC) ;",
    "**lakehouse Delta Lake** en médaillon Bronze / Silver / Gold, contrôlé par **Great Expectations** ;",
    "**cube Spark SQL** et indicateurs de décision (conversion, abandon, panier moyen) ;",
    "**modèle Spark MLlib** qui estime la probabilité d'achat d'une session et déclenche les relances, en direct et par lots ;",
    "**orchestration Airflow** et **suivi MLflow** (expériences, registre de modèles) ;",
    "**restitution** métier dans Superset et supervision temps réel dans Grafana ;",
    "**gouvernance** : catalogue et lignage OpenMetadata, pseudonymisation, consentement, droit à l'effacement, moindre privilège.",
  ]),
  P("Le choix d'architecture est **Kappa** : une seule chaîne de traitement en flux sert à la fois le temps réel et le recalcul de l'historique, par relecture du journal Kafka. Ce rapport décrit les données, l'architecture, chaque volet technique, les résultats mesurés et leurs limites. Les résultats cités sont lus dans les fichiers produits par les jobs (`resultats/chiffres_cles.json` et fichiers associés). Le README du dépôt donne la procédure complète pour tout reproduire."),
);

// 2. Données
body.push(
  H1("2. Données"),
  H2("2.1 Le jeu de données REES46"),
  P("Le jeu « [eCommerce behavior data from multi category store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) », fourni par [REES46](https://rees46.com/) et publié sur Kaggle, décrit le comportement des visiteurs d'un grand site multi-catégories. Ses droits restent à ses auteurs ; l'usage en est gratuit à condition de citer la source. Chaque ligne est un événement : horodatage, type (`view`, `cart`, `purchase`), produit, catégorie, marque, prix, identifiant utilisateur et identifiant de session. Nous utilisons le mois d'octobre 2019."),
  tableTitle("volumétrie du mois complet et de l'échantillon traité"),
  table(["Mesure", "Octobre 2019 complet", "Échantillon (1 utilisateur sur 4)"], [
    ["Événements", L.int(DS.full_month.events), L.int(DS.sample.events)],
    ["Utilisateurs", L.int(DS.full_month.users), L.int(DS.sample.users)],
    ["Produits", L.int(DS.full_month.products), "-"],
    ["Sessions (identifiant REES46)", "-", L.int(DS.sample.sessions)],
    ["Vues / paniers / achats", "-", `${L.int(DS.sample.views)} / ${L.int(DS.sample.carts)} / ${L.int(DS.sample.purchases)}`],
    ["Période", "01/10/2019 - 31/10/2019", `${L.date(DS.sample.start)} - ${L.date(DS.sample.end)}`],
  ], [30, 30, 40], { align: [AlignmentType.LEFT, R, R] }),
  H2("2.2 Échantillonnage"),
  P(`Rejouer en flux les ${L.int(DS.full_month.events)} événements du mois serait trop long sur une machine de démonstration. \`generator/prepare_dataset.py\` (Spark) convertit le CSV compressé en Parquet, puis garde **un utilisateur sur ${DS.sample.sample_mod}** (\`xxhash64(user_id) mod ${DS.sample.sample_mod} = 0\`). On échantillonne par utilisateur et non par ligne : le parcours complet de chaque client retenu est conservé, avec ses sessions, ses paniers et son historique. L'échantillon est trié par \`event_time\` pour être rejoué dans l'ordre. Le script produit aussi le référentiel des utilisateurs, le catalogue produits et \`stats.json\`, source des volumes ci-dessus.`),
  H2("2.3 Clients synthétiques et simulateur du site"),
  P(`REES46 ne contient aucune donnée personnelle. Pour démontrer la capture de changements (CDC) et les traitements RGPD, \`generator/seed_customers.py\` crée dans PostgreSQL un client fictif par utilisateur du mois (**${L.int(DS.full_month.users)} clients**, bibliothèque Faker, graine fixe) : nom, prénom, email, téléphone, ville et consentement marketing (accordé par 62 % des clients). Aucune donnée réelle n'est utilisée.`),
  P("Le simulateur `generator/replay_events.py` joue le rôle du site : il publie les événements dans Kafka à une cadence réglable (2 000 événements/s), crée une commande dans PostgreSQL pour chaque achat, fait évoluer les commandes (payée, expédiée, livrée ou annulée) et modifie le consentement de quelques clients. Il injecte volontairement des anomalies pour éprouver les contrôles qualité : 0,05 % d'événements corrompus (prix négatif, session vide, type inconnu, date invalide) et 0,1 % de doublons d'envoi. Le tirage part d'une graine fixe, ce qui rend deux exécutions comparables."),
);

// 3. Architecture
body.push(
  H1("3. Architecture Kappa et médaillon"),
  ...figure(path.join(L.DOCS, "architecture.png"), "architecture de ShopPulse (schéma docs/architecture.png)", 600),
  H2("3.1 Pourquoi Kappa plutôt que Lambda"),
  P("Les données de ShopPulse sont des événements par nature : clics, ajouts au panier, achats, modifications de clients et de commandes. Une architecture Lambda aurait imposé deux implémentations de la même logique, une pour l'historique et une pour le temps réel, avec le risque qu'elles divergent. En Kappa, **une seule chaîne de traitement en flux** produit les données : la logique métier (validation, déduplication, sessionisation) est écrite une seule fois dans `spark/transforms.py`, la pseudonymisation dans `spark/common.py`, et les deux servent au flux comme au rejeu."),
  tableTitle("comparaison des deux architectures pour notre cas"),
  table(["Critère", "Lambda", "Kappa (retenu)"], [
    ["Logique métier", "deux implémentations (batch + vitesse)", "une seule (`transforms.py`)"],
    ["Recalcul de l'historique", "relance du batch", "relecture du journal Kafka"],
    ["Cohérence temps réel / historique", "à réconcilier", "garantie par construction"],
    ["Coût d'exploitation", "deux chaînes à maintenir", "une chaîne + rejeu ponctuel"],
    ["Limite principale", "complexité", "rétention du journal, coût du rejeu"],
  ], [26, 37, 37]),
  H2("3.2 Médaillon Bronze / Silver / Gold"),
  ...bullets([
    "**Bronze** : les messages Kafka tels que reçus, sans perte, enrichis de l'horodatage d'ingestion, de la source et de l'offset. C'est aussi le journal de secours au-delà de la rétention Kafka.",
    "**Silver** : données typées, conformes, dédoublonnées, avec un client pseudonymisé ; les rejets partent en quarantaine avec leur motif ; le CDC est appliqué par MERGE aux tables clients et commandes.",
    "**Gold** : tables métier prêtes à l'emploi : sessions, cube, KPI quotidiens et horaires, meilleurs produits, variables du modèle et scores.",
  ]),
  P("Le lakehouse est stocké sur **MinIO** (stockage objet compatible S3) au format **Delta Lake** : transactions ACID, schéma contrôlé, historique des versions (time travel), MERGE, DELETE et VACUUM, indispensables pour le CDC et le droit à l'effacement."),
  H2("3.3 Choix techniques"),
  tableTitle("composants et rôle"),
  table(["Volet", "Outil", "Rôle dans ShopPulse"], [
    ["Ingestion", "Kafka 4.3 (KRaft), Debezium 2.7", "journal des clics, capture des changements PostgreSQL"],
    ["Traitement", "Spark 3.5 Structured Streaming", "pipeline Kappa unique, micro-batchs de 15 s"],
    ["Stockage", "Delta Lake 3.2 sur MinIO", "médaillon, ACID, time travel"],
    ["Qualité", "Great Expectations 1.x", "attentes par micro-batch, checkpoint et Data Docs"],
    ["Analyse", "Spark SQL, Thrift Server, MLlib", "cube OLAP, SQL direct sur Delta, modèle de conversion"],
    ["MLOps", "Airflow 2.10, MLflow 2.19", "orchestration, suivi des runs, registre"],
    ["Restitution", "Superset 4.1, Grafana, Prometheus", "tableau de bord métier, supervision du flux et de Kafka"],
    ["Gouvernance", "OpenMetadata 1.13", "catalogue, lignage, étiquettes PII"],
    ["Déploiement", "Docker Compose", "toute la pile sur un poste, par profils"],
  ], [18, 32, 50]),
  H2("3.4 Limites de l'approche Kappa"),
  ...bullets([
    "**Rétention du journal** : Kafka conserve 30 jours de messages ; au-delà, le rejeu doit repartir de la couche Bronze (qui garde tout le brut en Delta, 90 jours, avec time travel).",
    "**Coût du rejeu** : recalculer l'historique, c'est relire tout le topic. Sur notre échantillon, cela prend environ cinq minutes, mais ce temps croît avec la profondeur d'historique.",
    "**État du streaming** : la sessionisation garde en mémoire les sessions ouvertes (RocksDB borné) ; celles qui le sont encore quand le flux s'arrête doivent être clôturées à part (section 5.5).",
  ]),
);

// 4. Ingestion
body.push(
  H1("4. Ingestion"),
  H2("4.1 Kafka : le journal des clics"),
  P("Kafka 4.3 tourne en mode KRaft (sans ZooKeeper). Le topic `ecom.events` a 3 partitions, une compression lz4 et une **rétention de 30 jours**, qui définit la fenêtre de rejeu Kappa. La clé de message est l'identifiant de session : tous les événements d'une session arrivent dans la même partition, dans l'ordre. Chaque événement porte un `event_id` (empreinte MD5 de ses champs), qui permet de détecter les doublons d'envoi."),
  H2("4.2 Debezium : capture des changements de la base opérationnelle"),
  P("La base PostgreSQL `shop` contient les clients et les commandes, mises à jour par le site. Debezium (Kafka Connect) lit le journal de transactions (WAL, plugin `pgoutput`) et publie chaque INSERT, UPDATE et DELETE dans les topics `shop.public.customers` et `shop.public.orders`. Aucun traitement analytique n'interroge la base opérationnelle ; seule la tâche d'effacement RGPD (section 10.3) y lit les demandes et y supprime le client."),
  ...bullets([
    "publication limitée aux deux tables utiles (`dbz_publication`) et slot de réplication dédié ;",
    "compte `debezium` avec le seul droit de réplication et un SELECT sur ces deux tables ;",
    "mot de passe injecté par variable d'environnement (`EnvVarConfigProvider`), jamais écrit dans la configuration du connecteur ;",
    "les suppressions (DELETE) sont propagées : c'est ce qui permet au droit à l'effacement d'atteindre le lakehouse.",
  ]),
  P(`Sur l'exécution complète, Bronze a reçu **${L.int(bronzeEvents)} messages de clics** (les ${L.int(DS.sample.events)} événements de l'échantillon, plus ${L.int(injected)} doublons d'envoi injectés). Il contient aussi **${L.int(T["bronze.cdc"])} messages CDC** (création des ${L.int(DS.full_month.users)} clients, ${L.int(T["silver.orders"])} commandes et leurs changements de statut, changements de consentement), comptés après la démonstration d'effacement de la section 10.3, qui a retiré un client et ses ${rgpd.avant_effacement["postgres.orders"]} commandes.`),
);

// 5. Lakehouse et qualité
const qRows = Object.entries(q).sort((a, b) => b[1] - a[1]).map(([k, v]) => [`\`${k}\``, L.int(v), L.pct(v / qTotal, 1)]);
body.push(
  H1("5. Lakehouse et qualité des données"),
  H2("5.1 Le pipeline de streaming"),
  P("Le service `streaming` exécute `spark/pipeline.py`, une application Spark Structured Streaming qui enchaîne sept requêtes, chacune avec son point de reprise (checkpoint) : Bronze clics, Bronze CDC, Silver événements, Silver quarantaine, Silver CDC, Gold sessions et scoring des paniers (section 7.6). Les micro-batchs partent toutes les 15 secondes."),
  tableTitle("tables du lakehouse et volumes (fin d'exécution)"),
  table(["Table", "Contenu", "Lignes"], [
    ["`bronze/events`", "clics bruts, JSON tel que reçu", L.int(T["bronze.events"])],
    ["`bronze/cdc`", "événements Debezium bruts", L.int(T["bronze.cdc"])],
    ["`silver/events`", "clics conformes, typés, dédoublonnés, pseudonymisés", L.int(T["silver.events"])],
    ["`silver/events_quarantine`", "rejets avec motif", L.int(T["silver.events_quarantine"])],
    ["`silver/customers`", "clients à jour (MERGE CDC), PII masquées", L.int(T["silver.customers"])],
    ["`silver/orders`", "commandes à jour (MERGE CDC)", L.int(T["silver.orders"])],
    ["`gold/sessions`", "une ligne par session terminée", L.int(T["gold.sessions"])],
    ["`gold/cube_sales`", "cube jour x catégorie x marque", L.int(T["gold.cube_sales"])],
    ["`gold/ml_features`, `gold/session_scores`", "variables et scores du modèle", L.int(T["gold.session_scores"])],
    ["`gold/live_scores`", "notations des paniers en temps réel", L.int(T["gold.live_scores"])],
  ], [30, 52, 18], { align: [AlignmentType.LEFT, AlignmentType.LEFT, R] }),
  ...(C.bronze_events && C.bronze_events.supprimes_rgpd ? [
    P(`Ces volumes sont relevés après la démonstration d'effacement RGPD (section 10.3) : sur les ${L.int(bronzeEvents)} messages de clics reçus, ${L.int(C.bronze_events.supprimes_rgpd)} ont été supprimés avec le client de démonstration.`),
  ] : []),
  ...(C.stockage_minio ? [
    tableTitle("contenu du bucket MinIO `lakehouse` (lu par l'API S3, journaux Delta compris)".replace(/`/g, "")),
    table(["Préfixe", "Objets", "Volume"], Object.entries(C.stockage_minio).map(([k, v]) =>
      [`\`${k}/\``, L.int(v.objets), L.bytes(v.octets)]),
    [50, 25, 25], { align: [AlignmentType.LEFT, R, R] }),
  ] : []),
  H2("5.2 Règles de qualité et quarantaine"),
  P("À l'entrée de Silver, `transforms.parse_events` type chaque message et lui attribue, le cas échéant, un motif de rejet : identifiant ou date manquants ou invalides, type d'événement inconnu, produit ou utilisateur absents, session vide, prix négatif ou supérieur à 50 000. Les lignes rejetées ne sont pas perdues : elles partent dans `silver/events_quarantine` avec leur charge brute (l'identifiant client y est masqué) pour analyse."),
  tableTitle(`événements en quarantaine par motif (${L.int(qTotal)} au total)`),
  table(["Motif", "Événements", "Part"], qRows, [50, 25, 25], { align: [AlignmentType.LEFT, R, R] }),
  P(`Les quatre motifs observés correspondent exactement aux quatre types d'anomalies injectés par le simulateur. Les doublons d'envoi sont supprimés par \`dropDuplicatesWithinWatermark(event_id)\` (filigrane de 10 minutes) : **silver/events contient ${L.int(S.lignes)} lignes pour ${L.int(S.event_id_distincts)} identifiants distincts, soit ${L.int(S.doublons)} doublon**.${B ? ` Bronze en contenait ${L.int(B.doublons)} : les ${L.int(injected)} injectés par le simulateur et ${L.int(dupSource)} lignes strictement identiques déjà présentes dans REES46. Le contrôle inverse est fait aussi : ${B.event_id_perdus ? `${L.int(B.event_id_perdus)} identifiants de Bronze manquent en aval` : "chaque identifiant de Bronze se retrouve en Silver ou en quarantaine, **aucun n'est perdu**"}.` : ""}`),
  H2("5.3 Great Expectations"),
  P("Les contrôles sont formalisés avec Great Expectations 1.x (`quality/checks.py`), à deux niveaux :"),
  ...bullets([
    `**dans le flux** : chaque micro-batch est validé avant son écriture en Silver (identifiant non nul et unique, type dans {view, cart, purchase}, prix entre 0 et 50 000, session au format UUID, pseudonyme de 64 caractères…). Le résultat est journalisé dans la table Delta \`quality/ge_results\` et dans \`serving.quality_runs\` pour Grafana${qs.micro_batchs_valides ? ` : **${L.int(qs.micro_batchs_conformes)} micro-batchs conformes sur ${L.int(qs.micro_batchs_valides)}**, ${L.int(qs.lignes_validees)} lignes validées` : ""} ;`,
    `**dans le DAG Airflow** : la tâche \`qualite_entree_silver\` exécute un checkpoint GX sur les ${L.int(quality.rows)} lignes des dernières 24 heures d'ingestion et publie les **Data Docs**, liées depuis Superset et Grafana. Résultat : **${quality.successful}/${quality.evaluated} attentes respectées**. L'entrée étant brute, chaque règle tolère 0,5 % de lignes en écart (1 % pour le format de session, aucune pour la présence de \`event_id\`) ; les anomalies injectées en représentent 0,05 %. Un échec bloque la suite du DAG.`,
  ]),
  ...figure(L.capture("gx_data_docs"), "Data Docs Great Expectations du checkpoint d'entrée Silver", 560),
  H2("5.4 Exactement-une-fois"),
  P("Spark Structured Streaming garantit « au moins une fois » : après un redémarrage, le dernier micro-batch peut être rejoué. Pour obtenir un résultat « exactement une fois » de bout en bout :"),
  ...bullets([
    "tout ajout Delta dans un `foreachBatch` passe par `delta_append(...)`, qui pose les options `txnAppId` (nom de la requête) et `txnVersion` (numéro de batch) : Delta ignore un batch déjà validé ; le CDC est appliqué par MERGE sur la clé, sans effet s'il est rejoué ;",
    "toute écriture PostgreSQL (tables de supervision) enregistre le batch dans `batch_log` dans la même transaction (`first_time(...)`) : un batch rejoué n'est pas compté deux fois ;",
    "le résultat se vérifie : `spark.jobs.lake_stats` compte les `event_id` distincts de Silver.",
  ]),
  H2("5.5 Sessionisation (Gold)"),
  P("La table `gold/sessions` est produite en flux par une fenêtre de session (`session_window`) : une session se termine après **30 minutes d'inactivité**. Un filigrane (watermark) de 30 minutes sur le temps des événements permet à Spark de clôturer les sessions et de libérer leur état. Pour chaque session, on calcule le nombre de vues, d'ajouts au panier et d'achats, le nombre de produits, catégories et marques distincts, la durée, la valeur du panier et le chiffre d'affaires."),
  P("Une session est **convertie** si elle contient au moins un achat, et **abandonnée** si elle contient au moins un ajout au panier et aucun achat. Beaucoup d'achats REES46 n'ont pas d'événement `cart` préalable : le taux d'abandon se calcule donc sur les sessions avec panier, et non par différence entre paniers et achats. La clé d'une session Gold est le couple (`user_session`, `session_start`) : un même identifiant de session REES46 peut donner plusieurs sessions s'il contient une pause de plus de 30 minutes."),
  P(`Le filigrane a une conséquence : quand le flux s'arrête, les dernières sessions ne sont jamais émises, faute d'événement plus récent pour faire avancer le temps. ${flush ? `La tâche \`cloture_fin_de_flux\` du DAG les recalcule avec la même règle (\`transforms.sessionize\`) dès que le flux est inactif depuis 10 minutes. Elle a ajouté **${L.int(flush.sessions_cloturees)} sessions** à Gold et ramené l'écart de chiffre d'affaires entre Silver et Gold de ${L.dec(Math.abs(flush.ecart_ca_silver_gold_avant), 0)} $ à **${L.dec(Math.abs(flush.ecart_ca_silver_gold_apres), 0)} $**, pour un total de ${L.millions(G.chiffre_affaires, 3)}. Leurs clés sont conservées : si le flux reprend, il ne les écrit pas une seconde fois.` : `Le chiffre d'affaires de Gold est ainsi inférieur de ${L.dec(G.ecart_ca_silver_gold, 0)} $ à celui de Silver.`}`),
);

// 6. Cube et KPI
body.push(
  H1("6. Cube Spark SQL et indicateurs"),
  P("Le job `spark/jobs/build_cube.py`, lancé par Airflow, construit en Spark SQL les tables analytiques de la couche Gold et les publie dans la base PostgreSQL `serving` lue par Superset."),
  H2("6.1 Le cube des ventes"),
  P(`\`gold/cube_sales\` est un cube OLAP calculé par \`GROUP BY CUBE(event_date, category, brand)\` : toutes les combinaisons de jour, catégorie de premier niveau et marque, y compris les sous-totaux et le total général. La colonne \`grouping_level\` indique le niveau d'agrégation de chaque ligne (par exemple 5 = total par catégorie, 6 = total par marque), ce qui permet à Superset de lire directement le bon niveau sans recalcul. Pour garder un cube compact, seules les 40 marques au plus fort chiffre d'affaires sont détaillées, les autres étant regroupées dans « autres ». Le cube compte **${L.int(T["gold.cube_sales"])} lignes**. Mesures : événements, vues, paniers, achats, chiffre d'affaires et nombre approximatif de sessions.`),
  ...code([
    "SELECT event_date, category, brand,",
    "       grouping_id(event_date, category, brand) AS grouping_level, count(*) AS events,",
    "       round(sum(CASE WHEN event_type = 'purchase' THEN price ELSE 0 END), 2) AS revenue, ...",
    "FROM e GROUP BY CUBE(event_date, category, brand)",
  ]),
  H2("6.2 Indicateurs de décision"),
  P("`gold/kpi_daily` donne, par jour, les sessions, le taux de conversion, le nombre et le taux de paniers abandonnés, leur valeur, le chiffre d'affaires, le panier moyen et la durée moyenne des sessions. `gold/kpi_hourly` décrit le profil horaire de l'activité et `gold/top_products` les 200 produits au plus fort chiffre d'affaires."),
  tableTitle("indicateurs du mois (sessions Gold)"),
  table(["Indicateur", "Valeur", "Définition"], [
    ["Sessions terminées", L.int(G.sessions), "fenêtre de session, 30 min d'inactivité"],
    ["Taux de conversion", L.pct(G.taux_conversion), "sessions avec achat / sessions"],
    ["Sessions avec panier", L.int(G.sessions_avec_panier), "au moins un `cart`"],
    ["Taux d'abandon de panier", L.pct(G.taux_abandon_panier), "panier sans achat / sessions avec panier"],
    ["Valeur des paniers abandonnés", L.millions(G.valeur_paniers_abandonnes), "somme des paniers des sessions abandonnées"],
    ["Chiffre d'affaires (sessions)", L.millions(G.chiffre_affaires), "somme des achats des sessions"],
    ["Panier moyen", L.dec(G.panier_moyen) + " $", "CA / sessions converties"],
    ["Durée moyenne d'une session", L.dec(G.duree_moyenne_s, 1) + " s", "dernier moins premier événement"],
  ], [30, 20, 50], { align: [AlignmentType.LEFT, R, AlignmentType.LEFT] }),
  H2("6.3 Le lakehouse en SQL direct"),
  P(`Un **Spark Thrift Server** expose les tables Delta de la couche Gold en SQL (protocole HiveServer2), sans les copier. Superset s'y connecte en \`hive://\`, en plus de PostgreSQL. Les deux chemins donnent les mêmes valeurs et se complètent : PostgreSQL répond plus vite pour le tableau de bord, le serveur Thrift ouvre le détail (${L.int(G.sessions)} sessions) à tout outil JDBC. Son compte MinIO ne peut lire que la couche Gold.`),
);

// 7. Machine Learning
function importanceText() {
  const label = { duration_s: "la durée de la session", n_products: "le nombre de produits vus", prev_conv_rate: "le taux de conversion passé du client",
    n_views: "le nombre de vues", n_carts: "le nombre d'ajouts au panier", cart_ratio: "la part d'ajouts au panier", cart_value: "la valeur du panier",
    views_per_product: "le nombre de vues par produit", prev_conversions: "les achats passés du client", avg_view_price: "le prix moyen des produits vus" };
  const top = gbtImp.slice(0, 3).map(([n, v]) => `${label[n] || `\`${n}\``} (${L.pct(v, 0)})`);
  const sum = (names) => gbtImp.filter(([n]) => names.includes(n)).reduce((a, [, v]) => a + v, 0);
  const histo = sum(["prev_sessions", "prev_conversions", "prev_conv_rate", "prev_carts", "days_since_prev"]);
  const profil = sum(["tenure_days", "consent", "city_ohe"]);
  return `Les trois premières variables sont ${top[0]}, ${top[1]} et ${top[2]}. L'ensemble de l'historique du client pèse ${L.pct(histo, 0)}. Le profil synthétique (ancienneté, consentement, ville) ne pèse presque rien (${L.pct(profil, 1)}), ce qui est attendu puisqu'il est tiré au hasard : c'est un bon signe de l'absence de fuite. Le poids de la durée rappelle aussi une limite : elle n'est connue en entier qu'à la fin de la session, et vaut moins en cours de visite.`;
}
const splitVal = (ml.split_validation || "").replace("temporel<", "");
const depths = [...new Set(essais.map((e) => e.params.maxDepth))].sort((a, b) => a - b);
const iters = [...new Set(essais.map((e) => e.params.maxIter))].sort((a, b) => a - b);
body.push(
  H1("7. Machine Learning"),
  H2("7.1 Question et variables"),
  P("La question posée au modèle est : **cette session va-t-elle aboutir à un achat ?** Combinée à l'indicateur d'abandon, la probabilité d'achat permet de cibler les paniers abandonnés qui avaient le plus de chances d'aboutir, donc ceux qu'une relance a le plus de chances de récupérer."),
  P("`ml/features.py` construit `gold/ml_features`, une ligne par session Gold, avec 19 variables numériques et 2 catégorielles :"),
  tableTitle("variables du modèle"),
  table(["Famille", "Variables"], [
    ["Comportement dans la session", "`n_views`, `n_carts`, `n_products`, `n_categories`, `n_brands`, `avg_view_price`, `cart_value`, `duration_s`, `cart_ratio`, `views_per_product`"],
    ["Contexte", "`start_hour`, `day_of_week`, `main_category` (catégorielle)"],
    ["Historique du client (sessions précédentes uniquement)", "`prev_sessions`, `prev_conversions`, `prev_conv_rate`, `prev_carts`, `days_since_prev`"],
    ["Profil (référentiel CDC)", "`tenure_days` (ancienneté), `consent`, `city` (catégorielle)"],
  ], [32, 68]),
  H2("7.2 Éviter les fuites d'information"),
  ...bullets([
    "les variables qui contiennent la réponse (`n_purchases`, `revenue`) sont exclues ;",
    "l'historique du client est calculé sur une fenêtre qui s'arrête à la session **précédente** (`rowsBetween(unboundedPreceding, -1)`), jamais sur la session elle-même ni sur le futur ;",
    `le découpage est **temporel** : apprentissage sur les sessions antérieures au ${L.date(split)}, évaluation sur les jours suivants (le dernier quart du mois). Un découpage aléatoire aurait mélangé passé et futur et surestimé la qualité du modèle.`,
  ]),
  H2("7.3 Modèles comparés et réglage"),
  P(`Seules ${L.pct(G.taux_conversion)} des sessions sont converties. Les sessions positives reçoivent un poids égal au rapport négatifs/positifs (\`weightCol\`), pour que le modèle ne se contente pas de prédire « pas d'achat ». Deux familles Spark MLlib sont entraînées dans le même pipeline (indexation, encodage one-hot, assemblage) : une **régression logistique** standardisée (référence interprétable) et un **Gradient-Boosted Trees** (GBT). La métrique de choix est l'**AUC-PR**, adaptée aux classes déséquilibrées.`),
  P(`Les hyperparamètres du GBT sont choisis sur une **validation temporelle** : les derniers jours de la période d'apprentissage, à partir du ${L.date(splitVal)}. \`CrossValidator\` tirerait la validation au hasard et mélangerait passé et futur. Chaque essai est un run MLflow ; le meilleur réglage, **profondeur ${ml.gbt_retenu.maxDepth} et ${ml.gbt_retenu.maxIter} arbres**, est réentraîné sur toute la période d'apprentissage.`),
  tableTitle("AUC-PR de validation selon le réglage du GBT"),
  table(["Profondeur des arbres", ...iters.map((n) => `${n} arbres`)], depths.map((d) => [String(d), ...iters.map((n) => {
    const e = essais.find((x) => x.params.maxDepth === d && x.params.maxIter === n);
    const best = d === ml.gbt_retenu.maxDepth && n === ml.gbt_retenu.maxIter;
    return best ? `**${L.dec(e.val_auc_pr, 4)}**` : L.dec(e.val_auc_pr, 4);
  })]), [40, 30, 30], { align: [AlignmentType.LEFT, R, R] }),
  H2("7.4 Résultats et seuil de décision"),
  P(`Au seuil habituel de 0,5, le GBT retrouve ${L.pct(GBT.recall, 1)} des sessions qui achètent, mais sa précision n'est que de ${L.pct(GBT.precision, 1)} : la pondération privilégie le rappel, et deux sessions signalées sur trois n'aboutissent pas à un achat. Le seuil est donc choisi sur la validation : le plus bas qui atteint une **précision de ${L.pct(ml.precision_cible, 0)}**, soit **${L.dec(seuil, 2)}**. Il est enregistré avec le modèle dans MLflow (tag \`seuil_decision\`) et utilisé par les deux scorings.`),
  tableTitle(`résultats sur la période de test (sessions du ${L.date(split)} au 31/10/2019)`),
  table(["Métrique", "Régression logistique (0,5)", "GBT (0,5)", `GBT (seuil ${L.dec(seuil, 2)})`], [
    ["AUC-ROC", L.dec(LR.auc_roc, 3), `**${L.dec(GBT.auc_roc, 3)}**`, "identique"],
    ["AUC-PR", L.dec(LR.auc_pr, 3), `**${L.dec(GBT.auc_pr, 3)}**`, "identique"],
    ["Précision", L.dec(LR.precision, 3), L.dec(GBT.precision, 3), `**${L.dec(GBTo.precision, 3)}**`],
    ["Rappel", L.dec(LR.recall, 3), L.dec(GBT.recall, 3), L.dec(GBTo.recall, 3)],
    ["F1", L.dec(LR.f1, 3), L.dec(GBT.f1, 3), `**${L.dec(GBTo.f1, 3)}**`],
    ["VP / FP", `${L.int(LR.tp)} / ${L.int(LR.fp)}`, `${L.int(GBT.tp)} / ${L.int(GBT.fp)}`, `${L.int(GBTo.tp)} / ${L.int(GBTo.fp)}`],
  ], [16, 30, 26, 28], { align: [AlignmentType.LEFT, R, R, R] }),
  P(`Le GBT l'emporte nettement (AUC-PR ${L.dec(GBT.auc_pr, 3)} contre ${L.dec(LR.auc_pr, 3)}) : les interactions entre variables (panier rempli et historique d'achat, par exemple) échappent à un modèle linéaire. Avec le seuil optimisé, la précision mesurée sur le test, jamais vu, est de ${L.pct(GBTo.precision, 1)} : ${Math.abs(GBTo.precision - ml.precision_cible) <= 0.03 ? "la cible fixée sur la validation est tenue" : "elle s'écarte de la cible fixée sur la validation, signe que le comportement des clients évolue d'une semaine à l'autre"}. Les faux positifs passent de ${L.int(GBT.fp)} à ${L.int(GBTo.fp)}.`),
  ...figurePair(L.capture("ml_pr_curve"), L.capture("ml_importances"), "courbe précision-rappel sur le test et importance des variables du GBT (artefacts MLflow)"),
  P(importanceText()),
  H2("7.5 Ciblage quotidien des relances"),
  P(`\`ml/score.py\` charge le modèle « champion » du registre MLflow et note toutes les sessions (\`gold/session_scores\`). Une session est ciblée si **son panier est abandonné, si sa probabilité d'achat atteint le seuil et si le client a donné son consentement marketing**. Sur le mois : ${L.int(rel.paniers_abandonnes)} paniers abandonnés, dont ${L.int(rel.paniers_abandonnes_consentants)} de clients consentants, et **${L.int(rel.relances_ciblees)} relances ciblées**, soit ${L.millions(rel.valeur_paniers_relances)} de paniers.`),
  H2("7.6 Relances en temps réel"),
  P("Une relance n'a de valeur que si elle part vite. La septième requête du flux (`ml/live_scoring.py`) note donc, à chaque micro-batch, les sessions récentes qui contiennent un panier. Elle réutilise la sessionisation de Gold et les variables de l'entraînement, sans réécrire de règle, et n'utilise que l'historique connu à cet instant. Un panier en cours à fort potentiel donne une relance **programmée** ; après 30 minutes sans clic, la relance est **envoyée** ; si le client achète entre-temps, elle est **annulée**."),
  ...(live ? [P(`Sur le mois complet, ${L.int(live.sessions_panier_notees)} sessions avec panier ont été notées : **${L.int(live.relances_envoyees)} relances envoyées** (${L.millions(live.valeur_paniers_relances)} de paniers) et ${L.int(live.relances_annulees_par_achat)} annulées par un achat. ${live.relances_abandon_confirme_gold === live.relances_envoyees ? "Toutes les relances envoyées correspondent" : `${L.int(live.relances_abandon_confirme_gold)} des relances envoyées correspondent`} à un panier abandonné dans Gold, et ${L.int(live.relances_communes_batch)} des ${L.int(live.relances_batch)} relances du scoring quotidien se retrouvent en direct : les deux chemins appliquent bien la même règle. Les rares écarts viennent de clients qui ont deux sessions ouvertes en même temps, ou de paniers encore en cours à la fin du mois.`)] : []),
  ...figure(L.capture("grafana_relances"), "relances temps réel dans Grafana (clients pseudonymisés)", 460),
);

// 8. MLOps
body.push(
  H1("8. MLOps : Airflow et MLflow"),
  H2("8.1 Le DAG shoppulse_decisionnel"),
  P("Tout ce qui s'appuie sur le flux est orchestré par un DAG Airflow quotidien de 10 tâches : une exécution à la fois, une tâche à la fois (`max_active_tasks = 1`), et une relance automatique en cas d'échec."),
  ...figure(L.capture("airflow_dag_gantt"), "exécution complète du DAG dans Airflow ; l'entraînement occupe les deux tiers du temps", 440),
  tableTitle("tâches du DAG"),
  table(["#", "Tâche", "Rôle"], [
    ["1", "`fraicheur_flux`", "vérifie que le flux alimente encore la base de service"],
    ["2", "`qualite_entree_silver`", "checkpoint Great Expectations + Data Docs ; bloque le DAG en cas d'échec"],
    ["3", "`effacements_rgpd`", "traite les demandes d'effacement en attente"],
    ["4", "`cloture_fin_de_flux`", "ajoute à Gold les sessions restées ouvertes si le flux est arrêté"],
    ["5", "`features`", "construit `gold/ml_features`"],
    ["6", "`entrainement_mlflow`", "règle et entraîne LR et GBT, choisit le seuil, désigne le champion"],
    ["7", "`scoring_sessions`", "note les sessions avec le champion, cible les relances"],
    ["8", "`cube_et_kpi`", "cube Spark SQL, KPI, publication vers `serving`"],
    ["9", "`maintenance_delta`", "rétention, OPTIMIZE, VACUUM"],
    ["10", "`catalogue_metadonnees`", "régénère le catalogue de secours"],
  ], [6, 30, 64]),
  H2("8.2 MLflow : suivi et registre"),
  P(`Chaque essai et chaque modèle final est un run MLflow, avec ses paramètres et ses métriques. Les deux modèles finaux y gardent aussi leur modèle Spark ; le run du GBT porte en plus la courbe précision-rappel et l'importance des variables. Les modèles sont enregistrés dans le registre sous le nom \`shoppulse_conversion\` ; le meilleur reçoit l'alias **\`champion\`** (ici la version ${ml.version}). Le scoring charge toujours le modèle qui porte cet alias : en changer revient à déplacer l'alias, sans toucher au code. Les métadonnées MLflow sont dans PostgreSQL et les artefacts dans le bucket MinIO \`mlflow\`.`),
  ...figure(L.capture("mlflow_experience"), "MLflow : grille d'hyperparamètres, modèles finaux et versions enregistrées", 560),
  H2("8.3 Tests et intégration continue"),
  P(`\`pytest\` vérifie les règles partagées par le flux et le rejeu (rejets, déduplication, sessionisation, fin de flux), les relances temps réel, le choix du seuil, la couverture de l'effacement RGPD et les secrets donnés à chaque conteneur : ${D.tests ? `**${D.tests.tests} tests, ${D.tests.echecs} échec**` : "tests"} sur de petits jeux de données construits à la main. Un workflow GitHub Actions lance \`ruff\` puis ces tests à chaque envoi de code.`),
);

// 9. Restitution
body.push(
  H1("9. Restitution : Superset et Grafana"),
  P("Les outils de restitution n'accèdent jamais à la base opérationnelle. Ils lisent la base PostgreSQL `serving`, qui reçoit les tables Gold publiées par le DAG et les compteurs temps réel du flux, et la couche Gold par le serveur Thrift ; les deux accès sont **en lecture seule**."),
  H2("9.1 Superset : le tableau de bord métier"),
  P("Le tableau de bord « ShopPulse - Pilotage e-commerce » est créé par l'API de Superset (`infra/superset/provision.py`), ce qui le rend reproductible. Il comprend 15 graphiques : quatre indicateurs clés, CA et paniers abandonnés par jour, conversion et abandon par jour, CA par catégorie et top marques (lus dans le cube), entonnoir par catégorie, activité par heure, relances ciblées, top 20 produits, catalogue et deux graphiques en Spark SQL direct. Le script `check_charts.py` vérifie que chaque graphique renvoie des données. Le rôle `ShopPulse_Lecteur` donne à un analyste la consultation du tableau de bord, sans modification ni SQL libre."),
  ...figure(L.capture("superset_dashboard"), "tableau de bord métier Superset", 560),
  H2("9.2 Grafana : la supervision temps réel"),
  P("Le tableau de bord Grafana, provisionné avec ses sources de données, se rafraîchit toutes les 10 secondes. Il suit les événements ingérés, le chiffre d'affaires par minute, les sessions converties et abandonnées, la latence Kafka -> Silver, les rejets par motif, le résultat Great Expectations des derniers micro-batchs et les relances."),
  ...figure(L.capture("grafana_temps_reel"), "supervision Grafana pendant le rejeu", 510),
  P("Un second tableau de bord suit les échanges avec Kafka, à partir des mesures collectées par Prometheus. `kafka-exporter` donne le débit par topic ; le pipeline publie lui-même l'avancement de chaque requête (retard, débit, durée des micro-batchs), car Spark garde ses offsets dans ses checkpoints : le retard n'est visible que de son côté."),
  ...figure(L.capture("grafana_kafka"), `rejeu à blanc suivi par Prometheus : ${L.dec(bronzeEvents / 1e6, 1)} millions de messages relus en cinq minutes`, 540),
);

// 10. Gouvernance
const rgpdAll = [...rgpdRows.map((k) => [`\`${k}\``, L.int(rgpd.avant_effacement[k]), L.int((rgpd.apres_effacement || {})[k])]),
  ["**Total**", `**${L.int(rgpd.total_avant)}**`, `**${L.int(rgpd.total_apres)}**`]];
const half = (rows) => { const h = Math.ceil(rows.length / 2); return rows.slice(0, h).map((r, i) => [...r, ...(rows[h + i] || ["", "", ""])]); };
const zones = droits ? Object.keys(Object.values(droits.droits)[0]) : [];
body.push(
  H1("10. Gouvernance et RGPD"),
  P("Les clients sont fictifs, mais la plateforme est construite comme si elle traitait des données personnelles réelles."),
  H2("10.1 Pseudonymisation et minimisation"),
  ...bullets([
    "dès l'entrée en Silver, `user_id` est remplacé par `user_key` = SHA-256(sel secret + identifiant) ; le sel est dans `.env`, hors du dépôt ;",
    "le nom et le prénom sont supprimés en Silver ; l'email (`a***@domaine`) et le téléphone (`******12`) sont masqués ;",
    "Gold ne contient ni nom, ni email, ni téléphone : des agrégats, des pseudonymes et, pour le modèle, la ville du client ; la quarantaine masque l'identifiant dans la charge brute.",
  ]),
  H2("10.2 Consentement"),
  P("Le consentement marketing vient du référentiel clients et suit ses changements par CDC. Une relance n'est proposée que si `marketing_consent = true` : un client qui retire son consentement sort de la liste de ciblage au prochain scoring."),
  H2("10.3 Droit à l'effacement avec preuve"),
  P("`governance/rgpd_erase.py` (en ligne de commande, ou tâche Airflow sur la table `shop.erasure_requests`) supprime un client de bout en bout : DELETE dans PostgreSQL (propagé par CDC), DELETE dans toutes les tables Delta (par pseudonyme, ou par identifiant dans la charge brute de Bronze), puis **VACUUM** pour supprimer physiquement les anciens fichiers, sans quoi le time travel permettrait de relire les données. Un journal d'audit (`governance/erasure_log`) garde la trace de chaque demande : son numéro, sa date, le pseudonyme et le nombre de lignes par table. `governance/rgpd_audit.py` compte les lignes du client dans toutes les tables qui portent ses données, avant et après :"),
  tableTitle(`audit du client de démonstration ${rgpd.client_demo} (pseudonyme ${rgpd.pseudonyme})`),
  table(["Emplacement", "Avant", "Après", "Emplacement", "Avant", "Après"], half(rgpdAll), [26, 12, 12, 26, 12, 12],
    { align: [AlignmentType.LEFT, R, R, AlignmentType.LEFT, R, R] }),
  P("`gold/live_scores`, créée après ce relevé, est contrôlée elle aussi : un nouvel audit y trouve 0 ligne pour ce client. Deux limites sont assumées. Les messages bruts restent dans Kafka jusqu'à la fin de leur rétention (30 jours), délai compatible avec le délai de réponse d'un mois prévu par le RGPD. Un rejeu lancé dans cet intervalle recrée les sessions du client dans `gold/sessions_v2` : il faut alors relancer l'effacement, qui purge aussi cette table. La demande, elle, reste dans `shop.erasure_requests` avec l'identifiant du client : elle prouve qu'elle a été reçue, et le simulateur la lit pour ne plus rien envoyer pour ce client."),
  H2("10.4 Conservation, sécurité et accès"),
  ...bullets([
    "**conservation** : Bronze 90 jours et quarantaine 30 jours (`governance/maintenance.py`, tâche du DAG : DELETE, puis VACUUM des anciens fichiers 7 jours plus tard), Kafka 30 jours (réglages du topic et du broker) ; la même tâche compacte les tables Gold (OPTIMIZE) ;",
    "**secrets** : dans `.env`, jamais versionné ; chaque conteneur ne reçoit que les siens ;",
    "**PostgreSQL** : compte `debezium` limité à la réplication de deux tables, compte `bi_reader` en lecture seule sur `serving` ;",
    "**MinIO** : un compte par composant, limité à ses couches ; le compte root est réservé à l'administration.",
  ]),
  ...(droits ? [
    tableTitle("droits mesurés sur MinIO (chaque compte essaie de lire et d'écrire dans chaque zone)"),
    table(["Compte", ...zones.map((z) => z)], Object.entries(droits.droits).map(([k, v]) => [`\`${k}\``, ...zones.map((z) => v[z])]),
      [24, ...zones.map(() => 76 / zones.length)], { align: [AlignmentType.LEFT, ...zones.map(() => AlignmentType.CENTER)] }),
    P("L : lecture ; E : écriture ; J : journal Delta seulement (schémas et volumes, aucune donnée) ; - : accès refusé."),
  ] : []),
  H2("10.5 Catalogue et lignage : OpenMetadata"),
  P(`OpenMetadata recense ${om ? `**${om.actifs} actifs**` : "les actifs"} de la plateforme : topics Kafka, tables PostgreSQL et Delta, modèle et tableaux de bord. Chacun a une description et une personne responsable. ${om ? `**${om.colonnes_personnelles_etiquetees} colonnes** portant une donnée personnelle y sont étiquetées (identifiant en clair, donnée directe, masquée, pseudonyme, quasi-identifiant) et ${om.liens_de_lignage} liens retracent le parcours d'une donnée, du site au tableau de bord. ` : ""}Les connecteurs officiels lisent PostgreSQL et Kafka ; pour Delta, \`infra/openmetadata/ingest.py\` lit seulement les journaux, avec un compte qui n'a pas accès aux données. Sur une machine modeste, \`governance/catalog.py\` produit un catalogue de secours à partir des mêmes définitions (annexe A).`),
  ...figureStack([[L.capture("openmetadata_lignage_amont"), 600], [L.capture("openmetadata_lignage_aval"), 600], [L.capture("openmetadata_colonnes"), 450]],
    "OpenMetadata : lignage de gold/sessions, en amont puis en aval, et deux colonnes étiquetées de la table clients"),
);

// 11. Rejeu Kappa
body.push(
  H1("11. Démonstration du rejeu Kappa"),
  P("Pour démontrer l'intérêt de Kappa, on change une règle métier : le seuil d'inactivité qui clôt une session passe de **30 à 15 minutes**. Le même pipeline est relancé en mode rejeu : il relit le topic `ecom.events` depuis le début avec la nouvelle règle et écrit `gold/sessions_v2`, sans toucher à `gold/sessions`."),
  ...code([
    "docker compose run --rm --no-deps --name sp-replay -e STATE_STORE=memory streaming \\",
    "       python -m spark.pipeline --replay v2 --gap 15",
    "# quand il ne reste aucun message à lire (Grafana), dans un autre terminal :",
    "docker stop sp-replay",
    "docker compose run --rm --no-deps batch python -m spark.jobs.compare_versions --version v2",
  ]),
  P(`\`compare_versions\` compare les deux versions sur la même période de temps simulé (jusqu'au ${L.dateTime(rejeu.periode_jusqu_a)}) :`),
  tableTitle("logique v1 (30 min) et v2 (15 min) sur la même période"),
  table(["Indicateur", "v1 (30 min)", "v2 (15 min)", "Écart"], [
    ["Sessions", L.int(v1.sessions), L.int(v2.sessions), signed(delta(v1.sessions, v2.sessions))],
    ["Taux de conversion", L.pct(v1.taux_conversion), L.pct(v2.taux_conversion), signed(delta(v1.taux_conversion, v2.taux_conversion))],
    ["Taux d'abandon de panier", L.pct(v1.taux_abandon_panier), L.pct(v2.taux_abandon_panier), signed(delta(v1.taux_abandon_panier, v2.taux_abandon_panier))],
    ["Durée moyenne (s)", L.dec(v1.duree_moyenne_s, 1), L.dec(v2.duree_moyenne_s, 1), signed(delta(v1.duree_moyenne_s, v2.duree_moyenne_s))],
    ["Chiffre d'affaires", L.millions(v1.chiffre_affaires, 3), L.millions(v2.chiffre_affaires, 3), signed(delta(v1.chiffre_affaires, v2.chiffre_affaires), 2)],
  ], [34, 22, 22, 22], { align: [AlignmentType.LEFT, R, R, R] }),
  P(`Avec un seuil plus court, une même visite est coupée plus souvent : il y a ${L.pct(delta(v1.sessions, v2.sessions), 1)} de sessions en plus, plus courtes (${L.dec(v2.duree_moyenne_s, 1)} s contre ${L.dec(v1.duree_moyenne_s, 1)} s), et le taux de conversion baisse légèrement parce que les achats se répartissent sur davantage de sessions. Le chiffre d'affaires reste quasiment identique : la nouvelle règle redécoupe les sessions sans perdre d'achats. Le métier peut donc comparer deux définitions sur tout l'historique avant d'en adopter une, ce que Kappa permet avec une seule base de code.`),
  P("Pour relancer ce rejeu, on supprime d'abord son checkpoint et la table `gold/sessions_v2`, sinon l'exactement-une-fois ignorerait les batchs déjà écrits. L'option `--essai` relit tout le journal sans rien écrire : elle sert à montrer un rejeu en direct."),
);

// 12. Limites et perspectives
body.push(
  H1("12. Limites et perspectives"),
  H2("12.1 Limites"),
  ...bullets([
    `**Données** : un échantillon d'un utilisateur sur ${DS.sample.sample_mod} d'un seul mois ; des profils clients synthétiques (le modèle n'en tire aucun signal, ce qui est attendu).`,
    "**Rejeu accéléré** : le simulateur rejoue un mois en environ 1 h 30. Les sessions sont reconstruites sur le temps des événements, donc correctes, mais les latences et le nombre de micro-batchs n'ont pas de sens métier.",
    "**Modèle** : il apprend sur des sessions terminées et note aussi des sessions en cours, dont la durée et le nombre de vues sont encore partiels. Un mois de données ne permet pas de mesurer sa dérive.",
    "**Relances** : elles sont calculées et publiées, pas envoyées à de vrais clients ; leur effet sur les ventes n'est pas mesuré.",
    "**Exploitation** : un seul nœud Spark (`local[*]`) et un seul broker Kafka, échanges internes non chiffrés.",
    "**Effacement** : les messages restent dans Kafka jusqu'à la fin de la rétention, et la demande garde l'identifiant du client dans PostgreSQL.",
  ]),
  H2("12.2 Perspectives"),
  ...bullets([
    "envoyer les relances et mesurer leur effet par un test A/B : c'est la seule façon de connaître le chiffre d'affaires récupéré ;",
    "apprendre aussi sur des sessions tronquées, pour mieux noter les paniers en cours, et surveiller la dérive du modèle sur les mois suivants de REES46 ;",
    "passer à l'échelle : cluster Spark, trois brokers Kafka avec réplication, chiffrement TLS des échanges ;",
    "allonger la fenêtre de rejeu avec le stockage hiérarchisé de Kafka (tiered storage sur S3).",
  ]),
);

// 13. Conclusion
body.push(
  H1("13. Conclusion"),
  P(`ShopPulse couvre la chaîne décisionnelle complète demandée, de la capture des clics et des changements de la base jusqu'au tableau de bord, avec un lakehouse contrôlé, un modèle sans fuite d'information et un droit à l'effacement démontré de bout en bout. L'exécution complète traite ${L.int(bronzeEvents)} messages, écarte ${L.int(qTotal)} anomalies avec leur motif, ne laisse aucun doublon et reconstruit ${L.int(G.sessions)} sessions. Le modèle GBT atteint une AUC-PR de ${L.dec(GBT.auc_pr, 3)} sur des jours qu'il n'a jamais vus et cible ${L.int(rel.relances_ciblees)} relances auprès de clients consentants, que le flux sait aussi déclencher 30 minutes après le dernier clic.`),
  P("Le choix Kappa se vérifie en pratique : une seule logique métier sert le temps réel et l'historique, et un changement de règle se teste en rejouant le journal, sans second code. Les limites identifiées (mesure de l'effet des relances, sessions partielles, montée en charge) donnent la feuille de route des évolutions."),
);

// Annexes
const cat = D.catalogue.map((e) => [`\`${e.table}\``, e.description, e.responsable.split(" ")[0],
  e.colonnes.filter((c) => c.classification).map((c) => c.nom).join(", ") || "-"]);
body.push(
  H1c("Annexe A. Catalogue de métadonnées"),
  P("Extrait de `docs/catalogue/catalogue.md`, généré par `governance/catalog.py` (le fichier complet détaille aussi le schéma et la classification de chaque colonne)."),
  table(["Table", "Description", "Responsable", "Colonnes sensibles"], cat, [22, 45, 12, 21], { split: true }),
  H1c("Annexe B. Contribution de chacun"),
  P("Le projet a été construit en binôme ; chaque volet a une personne responsable, qui en a conduit la conception et en répond. Le détail figure dans la fiche de contribution individuelle."),
  table(["Volet", "Responsable", "Contenu"], [
    ["Ingestion", "Hibatallah BAETOUTY", "Kafka, simulateur, Debezium / CDC"],
    ["Lakehouse", "Hibatallah BAETOUTY", "pipeline Bronze / Silver / Gold, exactement-une-fois, sessionisation, fin de flux"],
    ["Qualité", "Hibatallah BAETOUTY", "règles de rejet, quarantaine, Great Expectations, Data Docs"],
    ["Restitution", "Hibatallah BAETOUTY", "Superset (tableau de bord, rôle lecteur), Grafana, Prometheus"],
    ["Cube", "Abdelali SAHIA", "cube Spark SQL, KPI, publication vers serving, Thrift Server"],
    ["Machine Learning", "Abdelali SAHIA", "variables, réglage et seuil, LR vs GBT, scoring et relances"],
    ["MLOps", "Abdelali SAHIA", "DAG Airflow, MLflow, registre"],
    ["Gouvernance", "Abdelali SAHIA", "RGPD, effacement, rétention, OpenMetadata, comptes MinIO"],
    ["Commun", "les deux", "architecture, Docker Compose, données, relances temps réel, rejeu Kappa, tests, rapport et soutenance"],
  ], [20, 26, 54]),
);

// ------------------------------------------------------------------ document
const doc = new Document({
  creator: "Hibatallah BAETOUTY, Abdelali SAHIA", lastModifiedBy: "Hibatallah BAETOUTY, Abdelali SAHIA",
  title: "ShopPulse - Rapport technique",
  description: "Rapport technique du projet ShopPulse (EMSI, Processus Décisionnel Big Data)",
  features: { updateFields: true },
  styles: {
    default: { document: { run: { font: FONT, size: 22, color: INK } } },
    paragraphStyles: [
      { id: "Heading1", name: "Heading 1", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 34, bold: true, color: ACCENT },
        paragraph: { spacing: { before: 360, after: 160 }, keepNext: true, outlineLevel: 0 } },
      { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 26, bold: true, color: ACCENT },
        paragraph: { spacing: { before: 240, after: 100 }, keepNext: true, outlineLevel: 1 } },
      { id: "Heading3", name: "Heading 3", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 23, bold: true, color: INK },
        paragraph: { spacing: { before: 160, after: 80 }, keepNext: true, outlineLevel: 2 } },
    ],
  },
  numbering: {
    config: [
      { reference: "puces", levels: [{ level: 0, format: LevelFormat.BULLET, text: "•", alignment: AlignmentType.LEFT,
        style: { paragraph: { indent: { left: 540, hanging: 270 } } } }] },
    ],
  },
  sections: [{
    properties: {
      titlePage: true,
      page: { size: { width: 11906, height: 16838 }, margin: { top: 1300, bottom: 1300, left: 1440, right: 1440 } },
    },
    headers: {
      first: new Header({ children: [new Paragraph("")] }),
      default: new Header({ children: [new Paragraph({ alignment: AlignmentType.RIGHT,
        children: [new TextRun({ text: "ShopPulse · Rapport technique", size: 17, color: MUTED })] })] }),
    },
    footers: {
      first: new Footer({ children: [new Paragraph("")] }),
      default: new Footer({ children: [new Paragraph({
        tabStops: [{ type: TabStopType.RIGHT, position: CONTENT_W }],
        children: [new TextRun({ text: "EMSI · Processus Décisionnel Big Data · H. BAETOUTY, A. SAHIA", size: 17, color: MUTED }),
          new TextRun({ children: ["\t", PageNumber.CURRENT, " / ", PageNumber.TOTAL_PAGES], size: 17, color: MUTED })] })] }),
    },
    children: withTableSpacing(body),
  }],
});

const out = path.join(L.OUT, "Rapport_ShopPulse.docx");
Packer.toBuffer(doc).then((buf) => {
  fs.writeFileSync(out, buf);
  console.log("écrit :", out);
});
