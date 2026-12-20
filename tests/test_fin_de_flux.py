"""Clôture de fin de flux : le job attend la fin du délai d'inactivité et renonce si le flux est actif."""
import datetime as dt

from spark.common import wait_for_idle

T0 = dt.datetime(2026, 12, 20, 12, 0, 0)


class Horloge:
    """Horloge simulée : dormir avance l'heure, sans attendre."""

    def __init__(self, depuis_min):
        self.t = T0 + dt.timedelta(minutes=depuis_min)
        self.pauses = 0

    def now(self):
        return self.t

    def sleep(self, secondes):
        self.t += dt.timedelta(seconds=secondes)
        self.pauses += 1


def test_flux_deja_inactif_pas_d_attente():
    h = Horloge(depuis_min=45)
    assert wait_for_idle(lambda: T0, 10, now=h.now, sleep=h.sleep) == 45
    assert h.pauses == 0


def test_rejeu_termine_depuis_peu_attend_la_fin_du_delai():
    h = Horloge(depuis_min=2)
    assert wait_for_idle(lambda: T0, 10, now=h.now, sleep=h.sleep) == 10
    assert h.pauses == 16        # 8 minutes, une vérification toutes les 30 s


def test_flux_actif_renonce_des_le_premier_ajout():
    h = Horloge(depuis_min=0)
    ajout = T0 + dt.timedelta(seconds=75)
    assert wait_for_idle(lambda: ajout if h.t >= ajout else T0, 10, now=h.now, sleep=h.sleep) is None
    assert h.t == T0 + dt.timedelta(seconds=90)


def test_force_sans_attente():
    h = Horloge(depuis_min=1)
    assert wait_for_idle(lambda: T0, 0, now=h.now, sleep=h.sleep) == 1
    assert h.pauses == 0
