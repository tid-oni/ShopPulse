"""Régénère le tableau de résultats de README.md (et de toute note Markdown de la racine qui porte les mêmes repères)
depuis resultats/*.json.

Aucun chiffre n'est recopié à la main : les tableaux sont écrits entre les repères
<!-- chiffres:debut --> et <!-- chiffres:fin -->. À lancer après chaque `spark.jobs.lake_stats` :
    python livrables/build/maj_docs.py
"""
import json
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def load(name, default=None):
    p = os.path.join(ROOT, "resultats", name)
    if not os.path.exists(p):
        return default
    with open(p, encoding="utf-8") as fh:
        return json.load(fh)


def n(x):
    return f"{round(x):,}".replace(",", " ")


def d(x, k=2):
    return f"{x:,.{k}f}".replace(",", " ").replace(".", ",")


def pct(x, k=2):
    return d(x * 100, k) + " %"


def m(x, k=2):
    return d(x / 1e6, k) + " M$"


def rows():
    c = load("chiffres_cles.json")
    ds, t, g, q = c["dataset"], c["tables"], c["gold_sessions"], c["quality_last_run"]
    s, ml, rv, rg, rel = c["silver_events"], c["ml_metrics"], c["rejeu_v2"], c["rgpd_demo"], c["relances"]
    gbt, lr, qs = ml["models"]["gbt"], ml["models"]["logistic_regression"], c["qualite_streaming"]
    out = [
        ("Dataset", f"oct. 2019 : {n(ds['full_month']['events'])} événements, {n(ds['full_month']['users'])} "
                    f"utilisateurs, {n(ds['full_month']['products'])} produits ; échantillon 1/{ds['sample']['sample_mod']} : "
                    f"{n(ds['sample']['events'])} événements, {n(ds['sample']['users'])} utilisateurs"),
        ("Bronze / Silver", f"{n(c['bronze_events']['recus'])} messages reçus ({n(t['bronze.events'])} après effacement "
                            f"RGPD) / {n(s['lignes'])} événements conformes, "
                            f"{n(s['doublons'])} doublon, {n(t['silver.events_quarantine'])} en quarantaine "
                            f"({len(c['quarantaine_par_motif'])} motifs)"),
        ("Qualité", f"{n(qs['micro_batchs_conformes'])}/{n(qs['micro_batchs_valides'])} micro-batchs Great Expectations "
                    f"conformes ; checkpoint Airflow {q['successful']}/{q['evaluated']}"),
        ("Gold", f"{n(g['sessions'])} sessions ; conversion {pct(g['taux_conversion'])} ; abandon panier "
                 f"{pct(g['taux_abandon_panier'])} ; valeur abandonnée {m(g['valeur_paniers_abandonnes'])}"),
        ("Chiffre d'affaires", f"Gold {m(g['chiffre_affaires'], 3)} ; Silver {m(s['chiffre_affaires'], 3)} ; "
                               f"écart {n(abs(g['ecart_ca_silver_gold']))} $"),
        ("ML", f"{'GBT' if ml['champion'] == 'gbt' else ml['champion']} champion : AUC-ROC {d(gbt['auc_roc'], 3)}, AUC-PR {d(gbt['auc_pr'], 3)}, "
               f"rappel {d(gbt['recall'], 3)}, précision {d(gbt['precision'], 3)} (seuil 0,5) ; régression logistique : "
               f"{d(lr['auc_roc'], 3)} / {d(lr['auc_pr'], 3)} ; split temporel < {ml['split'][-2:]}/10"),
    ]
    if ml.get("seuil_decision") is not None:
        o = gbt["seuil_optimise_metrics"]
        out.append(("Seuil optimisé", f"{d(ml['seuil_decision'])} (précision visée {pct(ml['precision_cible'], 0)}) : "
                                      f"précision {d(o['precision'], 3)}, rappel {d(o['recall'], 3)}, F1 {d(o['f1'], 3)}"))
    out.append(("Relances (batch)", f"{n(rel['relances_ciblees'])} paniers abandonnés ciblés, clients consentants "
                                    f"uniquement, {m(rel['valeur_paniers_relances'])} de paniers"))
    live = c.get("scoring_temps_reel")
    if live:
        out.append(("Scoring temps réel", f"{n(live['sessions_panier_notees'])} sessions avec panier notées ; "
                                          f"{n(live['relances_envoyees'])} relances ({m(live['valeur_paniers_relances'])}) ; "
                                          f"{n(live['relances_annulees_par_achat'])} annulées par un achat"))
    fin = c.get("fin_de_flux")
    if fin:
        out.append(("Clôture de fin de flux", f"{n(fin['sessions_cloturees'])} sessions ouvertes ajoutées à Gold, "
                                              f"écart de CA {n(abs(fin['ecart_ca_silver_gold_avant']))} $ -> "
                                              f"{n(abs(fin['ecart_ca_silver_gold_apres']))} $"))
    v1, v2 = rv["v1"], rv["v2"]
    out += [
        ("Rejeu Kappa v2 (15 min)", f"{n(v2['sessions'])} sessions ({d((v2['sessions'] / v1['sessions'] - 1) * 100, 1)} % "
                                    f"de plus), durée moyenne {d(v2['duree_moyenne_s'], 1)} s (contre {d(v1['duree_moyenne_s'], 1)} s)"),
        ("RGPD", f"client {rg['client_demo']} : {rg['total_avant']} lignes dans {len(rg['avant_effacement'])} emplacements "
                 f"contrôlés avant, {rg['total_apres']} après"),
    ]
    return out


def main():
    table = "| Indicateur | Valeur |\n|---|---|\n" + "\n".join(f"| {a} | {b} |" for a, b in rows())
    bloc = f"<!-- chiffres:debut -->\n{table}\n<!-- chiffres:fin -->"
    notes = sorted(n for n in os.listdir(ROOT) if n.endswith(".md") and n != "README.md")
    for name in ["README.md", *notes]:
        p = os.path.join(ROOT, name)
        with open(p, encoding="utf-8") as fh:
            s = fh.read()
        if name != "README.md" and "<!-- chiffres:debut -->" not in s:
            continue                        # note sans tableau de résultats
        new, k = re.subn(r"<!-- chiffres:debut -->.*?<!-- chiffres:fin -->", lambda _: bloc, s, flags=re.S)
        if k != 1:
            raise SystemExit(f"{name} : repères chiffres:debut / chiffres:fin introuvables")
        with open(p, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(new)
        print("mis à jour :", name)
    print(table)


if __name__ == "__main__":
    main()
