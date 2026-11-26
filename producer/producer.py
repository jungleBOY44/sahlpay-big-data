#!/usr/bin/env python3
"""
Générateur d'événements SahlPay (portefeuille mobile, entreprise fictive).

Modes :
  --mode merchants : écrit le référentiel data/merchants.json (300 lignes JSON)
                     et la vérité terrain des fraudes injectées data/fraud_ground_truth.json
  --mode file      : écrit un historique JSONL (ex. --n 50000 -> data/transactions_history.jsonl)
  --mode kafka     : publie en continu dans le topic Kafka "transactions" (ex. --rate 20 évts/s)

Un événement = un changement d'état d'une transaction :
  INITIATED -> AUTHORIZED -> COMPLETED (-> REVERSED)   ou   INITIATED -> (AUTHORIZED ->) REJECTED

Cas réels simulés volontairement :
  * ~5 % d'événements en retard (event_time antérieur de 1 à 15 min : téléphone hors réseau)
  * ~2 % de doublons (même tx_id, même status, même payload ré-émis)
  * scénarios de fraude : appareil partagé, transferts circulaires A->B->C->A, comptes collecteurs

La population (wallets, appareils, contacts, fraudeurs) est déterministe (--seed),
donc identique entre le mode file et le mode kafka.
"""
import argparse
import heapq
import json
import math
import os
import random
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

# --------------------------------------------------------------------------- référentiels
# (ville, latitude, longitude, poids, taux de rejet de base)
CITIES = [
    ("Casablanca", 33.5731, -7.5898, 0.28, 0.040),
    ("Rabat", 34.0209, -6.8416, 0.14, 0.035),
    ("Marrakech", 31.6295, -7.9811, 0.12, 0.050),
    ("Fes", 34.0181, -5.0078, 0.10, 0.055),
    ("Tanger", 35.7595, -5.8340, 0.10, 0.045),
    ("Agadir", 30.4278, -9.5981, 0.08, 0.050),
    ("Meknes", 33.8935, -5.5473, 0.06, 0.060),
    ("Oujda", 34.6814, -1.9086, 0.05, 0.080),
    ("Kenitra", 34.2610, -6.5802, 0.04, 0.060),
    ("Tetouan", 35.5889, -5.3626, 0.03, 0.065),
]
CITY_NAMES = [c[0] for c in CITIES]
CITY_WEIGHTS = [c[3] for c in CITIES]
CITY_REJECT = {c[0]: c[4] for c in CITIES}

# (catégorie, poids, montant médian MAD, sigma lognormale, préfixes de nom)
CATEGORIES = [
    ("epicerie", 0.25, 80, 0.8, ["Hanout", "Epicerie", "Superette"]),
    ("carburant", 0.10, 300, 0.5, ["Station"]),
    ("telecom", 0.10, 50, 0.6, ["Recharge", "Telecom Point"]),
    ("restauration", 0.16, 120, 0.7, ["Cafe", "Snack", "Restaurant"]),
    ("pharmacie", 0.10, 150, 0.8, ["Pharmacie"]),
    ("e-commerce", 0.12, 400, 1.0, ["Shop", "Store"]),
    ("transport", 0.09, 40, 0.6, ["Taxi", "Transport"]),
    ("vetements", 0.08, 350, 0.7, ["Boutique", "Mode"]),
]
NAME_WORDS = ["Atlas", "Oasis", "Medina", "Andalous", "Zitoun", "Nakhil", "Bahia", "Riad",
              "Amal", "Salam", "Noor", "Yasmine", "Sahara", "Rif", "Majorelle", "Kasbah"]

STATUSES = ["INITIATED", "AUTHORIZED", "COMPLETED", "REJECTED", "REVERSED"]

# --------------------------------------------------------------------------- fraudes injectées
SHARED_DEVICE = "D-f00d42"
SHARED_DEVICE_WALLETS = [f"W-{90001 + i}" for i in range(24)]
RINGS = [
    ["W-91001", "W-91002", "W-91003"],
    ["W-91011", "W-91012", "W-91013"],
    ["W-91021", "W-91022", "W-91023"],
]
COLLECTORS = ["W-92001", "W-92002"]

N_WALLETS = 5000          # W-10000 .. W-14999
N_MERCHANTS = 300         # M-001 .. M-300


def iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def lognormal(rng: random.Random, median: float, sigma: float) -> float:
    return round(rng.lognormvariate(math.log(median), sigma), 2)


# --------------------------------------------------------------------------- population
class Population:
    """Wallets, appareils, contacts P2P, commerçants. Déterministe pour un seed donné."""

    def __init__(self, seed: int):
        rng = random.Random(seed)
        self.merchants = self._build_merchants(rng)
        self.merchants_by_city = {c: [m for m in self.merchants if m["city"] == c] for c in CITY_NAMES}
        self.ecommerce = [m for m in self.merchants if m["category"] == "e-commerce"]
        # popularité type Zipf => un top 5 des commerçants qui a du sens
        self.merchant_weight = {m["merchant_id"]: 1.0 / (1 + (i % 60)) ** 0.8
                                for i, m in enumerate(rng.sample(self.merchants, len(self.merchants)))}

        self.wallets = [f"W-{10000 + i}" for i in range(N_WALLETS)]
        self.city = {}
        self.devices = {}
        used_devices = set()

        def new_device():
            while True:
                d = "D-" + "".join(rng.choice("0123456789abcdef") for _ in range(6))
                if d not in used_devices and d != SHARED_DEVICE:
                    used_devices.add(d)
                    return d

        prev_by_city = {}
        for w in self.wallets:
            c = rng.choices(CITY_NAMES, CITY_WEIGHTS)[0]
            self.city[w] = c
            if c in prev_by_city and rng.random() < 0.03:
                # téléphone familial partagé par 2 comptes (cas légitime => faux positif potentiel)
                self.devices[w] = [self.devices[prev_by_city[c]][0]]
            else:
                self.devices[w] = [new_device()]
            if rng.random() < 0.08:          # changement de téléphone
                self.devices[w].append(new_device())
            prev_by_city[c] = w

        # contacts P2P : ~35 % des comptes font des virements, 1 à 3 bénéficiaires habituels
        self.contacts = {}
        for w in self.wallets:
            if rng.random() < 0.35:
                k = rng.randint(1, 3)
                same_city = [x for x in rng.sample(self.wallets, 40) if self.city[x] == self.city[w] and x != w]
                pool = same_city if same_city and rng.random() < 0.7 else self.wallets
                self.contacts[w] = list({rng.choice(pool) for _ in range(k)} - {w})
        self.p2p_senders = [w for w, c in self.contacts.items() if c]

        # comptes frauduleux (identifiants hors plage normale => vérifiables)
        for w in SHARED_DEVICE_WALLETS:
            self.city[w] = "Casablanca"
            self.devices[w] = [SHARED_DEVICE]
        for ring, c in zip(RINGS, ["Casablanca", "Marrakech", "Tanger"]):
            for w in ring:
                self.city[w] = c
                self.devices[w] = [new_device()]
        for w, c in zip(COLLECTORS, ["Rabat", "Fes"]):
            self.city[w] = c
            self.devices[w] = [new_device()]

    @staticmethod
    def _build_merchants(rng: random.Random):
        merchants = []
        cat_names = [c[0] for c in CATEGORIES]
        cat_weights = [c[1] for c in CATEGORIES]
        cat_info = {c[0]: c for c in CATEGORIES}
        for i in range(1, N_MERCHANTS + 1):
            city, lat, lon, _, _ = CITIES[rng.choices(range(len(CITIES)), CITY_WEIGHTS)[0]]
            cat = rng.choices(cat_names, cat_weights)[0]
            prefix = rng.choice(cat_info[cat][4])
            merchants.append({
                "merchant_id": f"M-{i:03d}",
                "name": f"{prefix} {rng.choice(NAME_WORDS)} {i:03d}",
                "city": city,
                "category": cat,
                "latitude": round(lat + rng.gauss(0, 0.03), 6),
                "longitude": round(lon + rng.gauss(0, 0.03), 6),
            })
        return merchants

    def ground_truth(self):
        return {
            "shared_device": {"device_id": SHARED_DEVICE, "wallets": SHARED_DEVICE_WALLETS},
            "circular_transfers": RINGS,
            "collectors": COLLECTORS,
            "notes": "Scénarios injectés par producer.py ; tout autre cas signalé est un faux positif potentiel.",
        }


# --------------------------------------------------------------------------- simulateur
class Simulator:
    def __init__(self, pop: Population, seed: int, tx_start: int, fraud_rate: float,
                 late_rate: float = 0.05, dup_rate: float = 0.02):
        self.pop = pop
        self.rng = random.Random(seed + 1)
        self.next_tx = tx_start
        self.fraud_rate = fraud_rate
        self.late_rate = late_rate
        self.dup_rate = dup_rate
        self.heap = []            # (due_ts, seq, event, forced_delay)
        self.seq = 0
        self.stats = Counter()

    # -- création d'une transaction et de son cycle de vie
    def _tx_id(self):
        self.next_tx += 1
        return f"TX-{self.next_tx:08d}"

    def _pick_normal_tx(self):
        r = self.rng
        payer = r.choice(self.pop.wallets)
        if payer in self.pop.contacts and self.pop.contacts[payer] and r.random() < 0.45:
            return self._p2p(payer, r.choice(self.pop.contacts[payer]), lognormal(r, 300, 1.0))
        return self._p2m(payer)

    def _p2m(self, payer, device=None):
        r = self.rng
        city = self.pop.city[payer]
        if r.random() < 0.10:
            candidates = self.pop.ecommerce
        elif r.random() < 0.85 and self.pop.merchants_by_city[city]:
            candidates = self.pop.merchants_by_city[city]
        else:
            candidates = self.pop.merchants
        m = r.choices(candidates, [self.pop.merchant_weight[x["merchant_id"]] for x in candidates])[0]
        cat = next(c for c in CATEGORIES if c[0] == m["category"])
        channel = r.choices(["QR", "APP", "USSD"], [0.70, 0.25, 0.05])[0]
        if m["category"] == "e-commerce":
            channel = "APP"
        return {
            "type": "P2M", "payer_wallet": payer, "payee_id": m["merchant_id"],
            "device_id": device or r.choice(self.pop.devices[payer]),
            "city": m["city"], "channel": channel, "amount_mad": lognormal(r, cat[2], cat[3]),
        }

    def _p2p(self, payer, payee, amount, device=None):
        r = self.rng
        return {
            "type": "P2P", "payer_wallet": payer, "payee_id": payee,
            "device_id": device or r.choice(self.pop.devices[payer]),
            "city": self.pop.city[payer], "channel": r.choices(["APP", "USSD"], [0.8, 0.2])[0],
            "amount_mad": round(amount, 2),
        }

    def _pick_fraud_tx(self):
        r = self.rng
        scenario = r.choices(["shared_device", "ring", "collector"], [0.35, 0.30, 0.35])[0]
        self.stats[f"fraud_{scenario}"] += 1
        if scenario == "shared_device":
            payer = r.choice(SHARED_DEVICE_WALLETS)
            if r.random() < 0.6:
                return self._p2m(payer, device=SHARED_DEVICE)
            return self._p2p(payer, r.choice(self.pop.wallets), lognormal(r, 250, 0.6), device=SHARED_DEVICE)
        if scenario == "ring":
            ring = r.choice(RINGS)
            i = r.randrange(3)
            return self._p2p(ring[i], ring[(i + 1) % 3], r.uniform(1500, 1950))
        # collecteur : nombreux petits virements reçus de comptes distincts
        sender = r.choice(self.pop.wallets)
        return self._p2p(sender, r.choice(COLLECTORS), r.uniform(10, 49))

    def _schedule_transaction(self, now: float):
        r = self.rng
        base = self._pick_fraud_tx() if r.random() < self.fraud_rate else self._pick_normal_tx()
        tx = {"tx_id": self._tx_id(), **base}
        # ordre des champs identique à l'énoncé
        tx = {k: tx[k] for k in ["tx_id", "type", "payer_wallet", "payee_id", "device_id", "city", "channel", "amount_mad"]}
        p_reject = CITY_REJECT[tx["city"]] * (1.8 if tx["channel"] == "USSD" else 1.0)
        t = now
        self._push(t, {**tx, "status": "INITIATED"})
        if r.random() < p_reject:
            self._push(t + r.uniform(1, 3), {**tx, "status": "REJECTED"})
            return
        t += r.uniform(0.5, 2)
        self._push(t, {**tx, "status": "AUTHORIZED"})
        t += r.uniform(1, 5)
        if r.random() < 0.03:
            self._push(t, {**tx, "status": "REJECTED"})
            return
        self._push(t, {**tx, "status": "COMPLETED"})
        if r.random() < 0.01:
            self._push(t + r.uniform(60, 600), {**tx, "status": "REVERSED"})

    def _push(self, due, event, forced_delay=None):
        self.seq += 1
        heapq.heappush(self.heap, (due, self.seq, event, forced_delay))

    # -- émission
    def next_event(self, now: float):
        """Renvoie l'événement à émettre à l'instant `now` (avec event_time renseigné)."""
        if not self.heap or self.heap[0][0] > now:
            self._schedule_transaction(now)
        _, _, event, forced_delay = heapq.heappop(self.heap)
        event = dict(event)
        if "event_time" in event:                 # doublon : payload identique ré-émis
            self.stats["duplicates"] += 1
            return event
        delay = forced_delay
        if delay is None and self.rng.random() < self.late_rate:
            delay = self.rng.uniform(60, 900)     # 1 à 15 minutes de retard
        event["event_time"] = iso(now - (delay or 0))
        if delay:
            self.stats["late"] += 1
            event["_late_seconds"] = round(delay)
        self.stats[event["status"]] += 1
        if self.rng.random() < self.dup_rate:
            dup = {k: v for k, v in event.items() if not k.startswith("_")}
            self._push(now + self.rng.uniform(0.5, 5), dup)
        return event

    def late_demo_event(self, now: float, delay: float = 900):
        """Événement INITIATED d'une nouvelle transaction arrivant avec exactement `delay` s de retard."""
        base = self._pick_normal_tx()
        tx = {"tx_id": self._tx_id(), **base, "status": "INITIATED"}
        tx = {k: tx[k] for k in ["tx_id", "type", "payer_wallet", "payee_id", "device_id", "city",
                                 "channel", "status", "amount_mad"]}
        tx["event_time"] = iso(now - delay)
        tx["_late_seconds"] = round(delay)
        self.stats["late_demo"] += 1
        return tx


def clean(event):
    """Retire les champs techniques (préfixe _) et ordonne comme dans l'énoncé."""
    keys = ["tx_id", "type", "payer_wallet", "payee_id", "device_id", "city", "channel",
            "status", "amount_mad", "event_time"]
    return {k: event[k] for k in keys}


# --------------------------------------------------------------------------- modes
def mode_merchants(args, pop):
    os.makedirs(os.path.dirname(args.merchants_out) or ".", exist_ok=True)
    with open(args.merchants_out, "w", encoding="utf-8") as f:
        for m in pop.merchants:
            f.write(json.dumps(m, ensure_ascii=False) + "\n")
    with open(args.truth_out, "w", encoding="utf-8") as f:
        json.dump(pop.ground_truth(), f, indent=2, ensure_ascii=False)
    print(f"{len(pop.merchants)} commerçants -> {args.merchants_out}")
    print(f"vérité terrain des fraudes -> {args.truth_out}")


def mode_file(args, pop):
    sim = Simulator(pop, args.seed, tx_start=0, fraud_rate=args.fraud_rate)
    start = datetime.fromisoformat(args.start.replace("Z", "+00:00")).timestamp()
    now = start
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        for _ in range(args.n):
            now += sim.rng.expovariate(args.sim_rate)
            f.write(json.dumps(clean(sim.next_event(now))) + "\n")
    print(f"{args.n} événements -> {args.out}  (période {iso(start)} .. {iso(now)})")
    print("stats :", dict(sim.stats))


def mode_kafka(args, pop):
    try:
        from kafka import KafkaProducer
    except ImportError:
        sys.exit("kafka-python manquant : pip install kafka-python==2.0.2")
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all", linger_ms=20,
    )
    # tx_id démarrant sur l'horloge => pas de collision entre deux lancements ni avec le mode file
    sim = Simulator(pop, args.seed + int(time.time()), tx_start=int(time.time()) * 10 % 10**8 + 10**8,
                    fraud_rate=args.fraud_rate)
    interval = 1.0 / args.rate
    next_tick = time.time()
    last_report = last_demo = time.time()
    sent = 0
    print(f"Publication sur {args.bootstrap} topic={args.topic} à {args.rate} évts/s (Ctrl+C pour arrêter)")
    try:
        while args.n is None or sent < args.n:
            now = time.time()
            if args.late_demo_every and now - last_demo >= args.late_demo_every:
                event = sim.late_demo_event(now)
                last_demo = now
                print(f"[LATE-DEMO] {event['tx_id']} {event['status']} city={event['city']} "
                      f"event_time={event['event_time']} envoyé à {iso(now)} (retard {event['_late_seconds']}s)",
                      flush=True)
            else:
                event = sim.next_event(now)
                if event.get("_late_seconds") and args.verbose_late:
                    print(f"[LATE] {event['tx_id']} {event['status']} event_time={event['event_time']} "
                          f"envoyé à {iso(now)} (retard {event['_late_seconds']}s)", flush=True)
            producer.send(args.topic, key=event["tx_id"], value=clean(event))
            sent += 1
            if now - last_report >= 10:
                print(f"[{iso(now)}] {sent} événements envoyés | {dict(sim.stats)}", flush=True)
                last_report = now
            next_tick += interval
            sleep = next_tick - time.time()
            if sleep > 0:
                time.sleep(sleep)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print(f"Arrêt : {sent} événements envoyés | {dict(sim.stats)}")


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    data_dir = os.path.normpath(os.path.join(here, "..", "data"))
    p = argparse.ArgumentParser(description="Générateur de transactions SahlPay")
    p.add_argument("--mode", choices=["merchants", "file", "kafka"], required=True)
    p.add_argument("--n", type=int, default=None, help="nombre d'événements (file: défaut 50000)")
    p.add_argument("--rate", type=float, default=20, help="kafka : événements par seconde")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--fraud-rate", type=float, default=0.02, help="part des transactions issues d'un scénario de fraude")
    p.add_argument("--out", default=os.path.join(data_dir, "transactions_history.jsonl"))
    p.add_argument("--merchants-out", default=os.path.join(data_dir, "merchants.json"))
    p.add_argument("--truth-out", default=os.path.join(data_dir, "fraud_ground_truth.json"))
    p.add_argument("--start", default="2026-11-15T00:00:00Z", help="file : début de la période simulée")
    p.add_argument("--sim-rate", type=float, default=0.35, help="file : débit simulé (évts/s)")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094"))
    p.add_argument("--topic", default="transactions")
    p.add_argument("--late-demo-every", type=float, default=0,
                   help="kafka : envoie toutes les N s un événement avec exactement 15 min de retard (démo watermark)")
    p.add_argument("--verbose-late", action="store_true", help="kafka : journalise chaque événement en retard")
    args = p.parse_args()

    pop = Population(args.seed)
    if args.mode == "merchants":
        mode_merchants(args, pop)
    elif args.mode == "file":
        args.n = args.n or 50000
        mode_file(args, pop)
    else:
        mode_kafka(args, pop)


if __name__ == "__main__":
    main()
