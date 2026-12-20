"""Rôle Superset en lecture seule pour les utilisateurs métier (moindre privilège).

- rôle « ShopPulse_Lecteur » = permissions de lecture du rôle Gamma (aucune écriture, pas de SQL Lab,
  pas d'administration des bases) + accès aux seuls jeux de données du dashboard ShopPulse ;
- compte « analyste » rattaché uniquement à ce rôle (mot de passe SUPERSET_ANALYST_PASSWORD, dans .env).

Exécution (après provision.py) : docker exec sp-superset python /app/pythonpath/roles.py
"""
import os

from superset.app import create_app

ROLE = "ShopPulse_Lecteur"
USER = "analyste"
WRITE_WORDS = ("write", "add", "edit", "delete", "export", "import", "copy", "override", "save", "upload",
               "share", "tag", "favorite", "csv", "post", "put", "sql")

app = create_app()
with app.app_context():
    from superset import db, security_manager as sm
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.dashboard import Dashboard

    role = sm.find_role(ROLE) or sm.add_role(ROLE)
    role.permissions = []
    for pv in sm.find_role("Gamma").permissions:   # lecture seulement
        name = pv.permission.name.lower()
        if not any(w in name for w in WRITE_WORDS):
            role.permissions.append(pv)

    dash = db.session.query(Dashboard).filter_by(slug="shoppulse").one()
    datasets = {c.datasource_id for c in dash.slices if c.datasource_type == "table"}
    for ds in db.session.query(SqlaTable).filter(SqlaTable.id.in_(datasets)):
        role.permissions.append(sm.add_permission_view_menu("datasource_access", ds.perm))

    user = sm.find_user(username=USER)
    if user is None:
        sm.add_user(USER, "Analyste", "ShopPulse", "analyste@shoppulse.local", [role],
                    password=os.environ["SUPERSET_ANALYST_PASSWORD"])
    else:
        user.roles = [role]
    db.session.commit()
    print(f"rôle {ROLE} : {len(role.permissions)} permissions (lecture), {len(datasets)} jeux de données ; "
          f"utilisateur « {USER} » rattaché à ce seul rôle")
