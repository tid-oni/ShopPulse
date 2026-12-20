"""Catalogue de métadonnées du lakehouse ShopPulse.

Pour chaque table : couche, description, responsable, source (lignage), classification des colonnes
(PII directe, pseudonyme, technique), schéma, volumétrie, taille, dernière mise à jour Delta.
Descriptions, responsables et lignage viennent de governance/metadonnees.py (partagé avec OpenMetadata).
Catalogue de secours : fonctionne sans le profil gov d'OpenMetadata, trop lourd pour une machine de 7 Go.
Sorties :
  docs/catalogue/catalogue.json, docs/catalogue/catalogue.md   (versionnés avec le code)
  serving.data_catalog                                           (consultable dans Superset)
"""
import json
import os

from delta.tables import DeltaTable

from governance.metadonnees import COLONNES, TABLES
from spark.common import lake, spark_session

OUT = "/opt/shoppulse/docs/catalogue"


def main():
    spark = spark_session("shoppulse-catalog", driver_memory="2g")
    entries = []
    for (layer, name), (desc, owner, sources, pii) in TABLES.items():
        p = lake(layer, name)
        if not DeltaTable.isDeltaTable(spark, p):
            continue
        t = DeltaTable.forPath(spark, p)
        detail = t.detail().first()
        last = t.history(1).first()
        df = spark.read.format("delta").load(p)
        if set(pii) - set(df.columns):      # catalogue faux, et effacement RGPD qui échouerait
            raise SystemExit(f"{layer}.{name} : colonnes déclarées sensibles mais absentes : {set(pii) - set(df.columns)}")
        entries.append({
            "table": f"{layer}.{name}", "couche": layer, "chemin": p, "description": desc,
            "responsable": owner, "sources": sources,
            "lignes": df.count(), "fichiers": detail["numFiles"],
            "taille_mo": round((detail["sizeInBytes"] or 0) / 1e6, 1),
            "partitions": detail["partitionColumns"],
            "derniere_maj": str(last["timestamp"]), "derniere_operation": last["operation"],
            "version_delta": last["version"],
            "colonnes": [{"nom": f.name, "type": f.dataType.simpleString(), "description": COLONNES.get(f.name, ""),
                          "classification": pii.get(f.name, "")} for f in df.schema.fields],
        })
        print(f"{layer}.{name}: {entries[-1]['lignes']} lignes")

    os.makedirs(OUT, exist_ok=True)
    with open(f"{OUT}/catalogue.json", "w", encoding="utf-8") as f:
        json.dump(entries, f, indent=2, ensure_ascii=False)
    with open(f"{OUT}/catalogue.md", "w", encoding="utf-8") as f:
        f.write("# Catalogue de métadonnées ShopPulse\n\n_Généré automatiquement par `governance/catalog.py`._\n\n")
        f.write("| Table | Description | Responsable | Sources | Lignes | Taille (Mo) | Colonnes sensibles |\n")
        f.write("|---|---|---|---|---:|---:|---|\n")
        for e in entries:
            sens = ", ".join(f"{c['nom']} ({c['classification']})" for c in e["colonnes"] if c["classification"])
            f.write(f"| `{e['table']}` | {e['description']} | {e['responsable']} | {', '.join(e['sources'])} "
                    f"| {e['lignes']:,} | {e['taille_mo']} | {sens or '-'} |\n")
        for e in entries:
            f.write(f"\n## {e['table']}\n\n{e['description']}  \nChemin : `{e['chemin']}` · partitions : "
                    f"{e['partitions'] or '-'} · dernière opération : {e['derniere_operation']} "
                    f"({e['derniere_maj']})\n\n| Colonne | Type | Description | Classification |\n|---|---|---|---|\n")
            for c in e["colonnes"]:
                f.write(f"| {c['nom']} | {c['type']} | {c['description'] or '-'} | {c['classification'] or '-'} |\n")

    rows = [(e["table"], e["couche"], e["description"], e["responsable"], ", ".join(e["sources"]),
             int(e["lignes"]), float(e["taille_mo"]), e["derniere_maj"],
             ", ".join(c["nom"] for c in e["colonnes"] if c["classification"])) for e in entries]
    (spark.createDataFrame(rows, "table_name string, couche string, description string, responsable string, "
                                 "sources string, lignes long, taille_mo double, derniere_maj string, "
                                 "colonnes_sensibles string")
     .write.format("jdbc").mode("overwrite")
     .option("url", os.environ.get("SERVING_JDBC_URL", "jdbc:postgresql://postgres:5432/serving"))
     .option("dbtable", "data_catalog").option("user", "postgres")
     .option("password", os.environ["POSTGRES_PASSWORD"]).option("driver", "org.postgresql.Driver").save())
    print(f"catalogue : {len(entries)} tables -> {OUT}")


if __name__ == "__main__":
    main()
