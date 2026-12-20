"""Simulateur du site ShopPulse.

- Rejoue les événements REES46 (ordre chronologique) dans le topic Kafka "ecom.events".
- Chaque achat crée une commande dans PostgreSQL (capturée ensuite par Debezium = flux CDC),
  puis les commandes évoluent (expédiée, livrée, annulée) et des clients changent leur consentement.
- Injecte volontairement quelques anomalies (doublons, prix négatifs, sessions vides...) pour
  démontrer les contrôles qualité à l'entrée de Silver.
- N'envoie plus rien pour un client qui a exercé son droit à l'effacement.

Variables : REPLAY_RATE (évts/s, défaut 2000), REPLAY_LIMIT (0 = tout), FAULT_RATE, DUP_RATE.
Usage     : python -m generator.replay_events [--reset | --suite]
--suite : une fois le mois rejoué, le site continue (démo en direct). Les mêmes parcours repartent avec des
dates de novembre, sinon Spark les écarterait comme trop anciens ; la position est gardée d'une fois sur l'autre.
"""
import argparse
import datetime as dt
import glob
import hashlib
import json
import os
import random
import time
from collections import deque

import psycopg2
import psycopg2.extras
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

EVENTS = "/opt/shoppulse/data/prepared/events"
STATE = "/opt/shoppulse/data/prepared/replay_state.json"
STATE_SUITE = "/opt/shoppulse/data/prepared/replay_state_suite.json"
SUITE_DAYS = 31   # octobre rejoué en novembre, sans trou
TOPIC = "ecom.events"
RATE = float(os.environ.get("REPLAY_RATE", "2000"))
LIMIT = int(os.environ.get("REPLAY_LIMIT", "0"))
FAULT_RATE = float(os.environ.get("FAULT_RATE", "0.0005"))
DUP_RATE = float(os.environ.get("DUP_RATE", "0.001"))
CHUNK = 2000

rnd = random.Random(7)


def ensure_topic(bootstrap):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if TOPIC not in admin.list_topics(timeout=10).topics:
        fs = admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1,
                                           config={"retention.ms": str(30 * 24 * 3600 * 1000),
                                                   "compression.type": "lz4"})])
        fs[TOPIC].result()
        print(f"topic {TOPIC} créé")


def load_state(path, reset=False):
    if reset or not os.path.exists(path):
        return {"file": 0, "row": 0, "sent": 0}
    with open(path) as f:
        return json.load(f)


def save_state(path, st):
    with open(path + ".tmp", "w") as f:
        json.dump(st, f)
    os.replace(path + ".tmp", path)


def iso_times(column, shift_days=0):
    """Horodatages ISO d'une colonne Arrow, décalés de shift_days jours."""
    if shift_days:
        column = pc.add(column, pa.scalar(dt.timedelta(days=shift_days)))
    return pc.strftime(column, format="%Y-%m-%dT%H:%M:%SZ").to_pylist()


def erased_clients(conn):
    """Clients effacés (RGPD) : ils n'ont plus de compte, donc plus de clics ni de commandes."""
    with conn.cursor() as cur:
        cur.execute("SELECT customer_id FROM erasure_requests")
        return {r[0] for r in cur.fetchall()}


def event_id(r):
    k = f"{r['event_time']}|{r['event_type']}|{r['product_id']}|{r['user_id']}|{r['user_session']}"
    return hashlib.md5(k.encode()).hexdigest()


def inject_fault(ev):
    kind = rnd.choice(["neg_price", "no_session", "bad_type", "bad_time"])
    ev = dict(ev)
    if kind == "neg_price":
        ev["price"] = -abs(ev["price"] or 1.0)
    elif kind == "no_session":
        ev["user_session"] = ""
    elif kind == "bad_type":
        ev["event_type"] = "clic"
    else:
        ev["event_time"] = "2019-13-45T99:00:00Z"
    return ev


class OrderBook:
    """Cycle de vie des commandes : paid -> shipped -> delivered (ou cancelled)."""

    def __init__(self, conn):
        self.conn = conn
        self.paid = deque()
        self.shipped = deque()

    def create(self, purchases):
        if not purchases:
            return
        with self.conn.cursor() as cur:
            ids = psycopg2.extras.execute_values(
                cur,
                "INSERT INTO orders (customer_id, user_session, product_id, price, status, event_time) "
                "VALUES %s RETURNING order_id",
                [(p["user_id"], p["user_session"], p["product_id"], p["price"], "paid", p["event_time"])
                 for p in purchases],
                fetch=True)
        self.paid.extend(i[0] for i in ids)

    def advance(self):
        ship, cancel, deliver = [], [], []
        while len(self.paid) > 30:
            oid = self.paid.popleft()
            (cancel if rnd.random() < 0.03 else ship).append(oid)
            if oid in ship:
                self.shipped.append(oid)
        while len(self.shipped) > 60:
            deliver.append(self.shipped.popleft())
        with self.conn.cursor() as cur:
            for status, ids in (("shipped", ship), ("cancelled", cancel), ("delivered", deliver)):
                if ids:
                    cur.execute("UPDATE orders SET status=%s, updated_at=now() WHERE order_id = ANY(%s)",
                                (status, ids))

    def consent_changes(self, user_ids):
        if not user_ids:
            return
        picked = rnd.sample(user_ids, k=min(2, len(user_ids)))
        with self.conn.cursor() as cur:
            cur.execute("UPDATE customers SET marketing_consent = NOT marketing_consent, updated_at = now() "
                        "WHERE customer_id = ANY(%s)", (picked,))


def main():
    ap = argparse.ArgumentParser()
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--reset", action="store_true", help="reprend le rejeu depuis le début du fichier")
    mode.add_argument("--suite", action="store_true", help="continue après la fin du mois, avec des dates de novembre")
    args = ap.parse_args()

    files = sorted(glob.glob(f"{EVENTS}/part-*.parquet"))
    if args.suite and load_state(STATE)["file"] < len(files):
        raise SystemExit("le mois n'est pas encore entièrement rejoué : --suite ferait écarter le reste comme trop ancien")
    state_path, shift = (STATE_SUITE, SUITE_DAYS) if args.suite else (STATE, 0)

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    ensure_topic(bootstrap)
    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 50, "compression.type": "lz4",
                         "batch.num.messages": 10000, "queue.buffering.max.messages": 500000, "acks": "1"})
    conn = psycopg2.connect(os.environ["SHOP_DB_URL"])
    conn.autocommit = True
    book = OrderBook(conn)

    st = load_state(state_path, args.reset)
    print(f"{len(files)} fichiers, reprise fichier {st['file']} ligne {st['row']}, cadence {RATE:.0f} évts/s")

    t_start, last_log, sent_session = time.time(), time.time(), 0
    for fi in range(st["file"], len(files)):
        pf = pq.ParquetFile(files[fi])
        row_in_file = 0
        for batch in pf.iter_batches(batch_size=CHUNK):
            n = batch.num_rows
            if fi == st["file"] and row_in_file + n <= st["row"]:
                row_in_file += n
                continue
            tbl = batch.to_pydict()
            tbl["event_time"] = iso_times(batch.column("event_time"), shift)
            rows = [dict(zip(tbl.keys(), vals)) for vals in zip(*tbl.values())]
            if fi == st["file"] and row_in_file < st["row"]:
                rows = rows[st["row"] - row_in_file:]
            gone = erased_clients(conn)
            rows = [r for r in rows if r["user_id"] not in gone]

            purchases, users = [], []
            t_chunk = time.time()
            for r in rows:
                r["event_id"] = event_id(r)
                ev = inject_fault(r) if rnd.random() < FAULT_RATE else r
                payload = json.dumps(ev, ensure_ascii=False)
                producer.produce(TOPIC, key=r["user_session"] or "", value=payload)
                if rnd.random() < DUP_RATE:
                    producer.produce(TOPIC, key=r["user_session"] or "", value=payload)
                if r["event_type"] == "purchase":
                    purchases.append(r)
                users.append(r["user_id"])
                producer.poll(0)
            producer.flush()
            book.create(purchases)
            book.advance()
            if rnd.random() < 0.3:
                book.consent_changes(users)

            row_in_file += n
            sent_session += len(rows)
            st.update(file=fi, row=row_in_file, sent=st["sent"] + len(rows))
            save_state(state_path, st)

            # cadence
            wait = len(rows) / RATE - (time.time() - t_chunk)
            if wait > 0:
                time.sleep(wait)
            if time.time() - last_log > 10:
                el = time.time() - t_start
                print(f"envoyés {st['sent']:,} (session {sent_session:,}, {sent_session / el:,.0f} évts/s) "
                      f"- temps simulé {tbl['event_time'][-1]}", flush=True)
                last_log = time.time()
            if LIMIT and sent_session >= LIMIT:
                print(f"limite {LIMIT} atteinte")
                return
        st.update(file=fi + 1, row=0)
        save_state(state_path, st)
    print("rejeu terminé")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("arrêt demandé : la position est gardée pour la prochaine fois")
