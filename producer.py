
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone


CITIES = {
    "Casablanca": {
        "prefix": "CAS",
        "stations": [f"S-CAS-{i:03d}" for i in range(1, 13)],
    },
    "Rabat": {
        "prefix": "RAB",
        "stations": [f"S-RAB-{i:03d}" for i in range(1, 13)],
    },
    "Marrakech": {
        "prefix": "MAR",
        "stations": [f"S-MAR-{i:03d}" for i in range(1, 13)],
    },
    "Tanger": {
        "prefix": "TNG",
        "stations": [f"S-TNG-{i:03d}" for i in range(1, 13)],
    },
}

VEHICLE_TYPES = ["BIKE", "EBIKE", "SCOOTER"]
STATUSES = ["ENDED", "ENDED", "ENDED", "CANCELLED", "FAULT"]

# Scénario : flux pendulaires à Casablanca
CAS_RESIDENTIAL = ["S-CAS-001", "S-CAS-002", "S-CAS-003"]
CAS_BUSINESS = ["S-CAS-008", "S-CAS-009", "S-CAS-010"]

# Scénario : boucle touristique à Marrakech
MAR_LOOP = ["S-MAR-001", "S-MAR-002", "S-MAR-003"]

# Scénario : véhicule présentant des pannes répétées
FAULT_VEHICLE_ID = "V-EB-FAULT-001"

# Scénario : station qui se vide continuellement
EMPTYING_STATION = "S-CAS-001"


def iso_timestamp(dt):
    return dt.astimezone(timezone.utc).isoformat(
        timespec="seconds"
    ).replace("+00:00", "Z")


def generate_event(index, mode="file"):
    now = datetime.now(timezone.utc)

    # En mode fichier, les événements couvrent les 30 derniers jours.
    if mode == "file":
        event_time = now - timedelta(
            seconds=random.randint(0, 30 * 24 * 3600)
        )
    else:
        event_time = now

    # Environ 5 % d'événements retardés (jusqu'à 15 minutes).
    if random.random() < 0.05:
        event_time -= timedelta(seconds=random.randint(1, 900))

    city = random.choice(list(CITIES.keys()))
    stations = CITIES[city]["stations"]

    hour = event_time.hour

    # Flux pendulaires matin et soir à Casablanca.
    if city == "Casablanca" and 7 <= hour <= 10:
        start_station = random.choice(CAS_RESIDENTIAL)
        end_station = random.choice(CAS_BUSINESS)

    elif city == "Casablanca" and 17 <= hour <= 20:
        start_station = random.choice(CAS_BUSINESS)
        end_station = random.choice(CAS_RESIDENTIAL)

    # Boucle touristique A -> B -> C -> A à Marrakech.
    elif city == "Marrakech" and index % 3 == 0:
        start_station = MAR_LOOP[0]
        end_station = MAR_LOOP[1]

    elif city == "Marrakech" and index % 3 == 1:
        start_station = MAR_LOOP[1]
        end_station = MAR_LOOP[2]

    elif city == "Marrakech":
        start_station = MAR_LOOP[2]
        end_station = MAR_LOOP[0]

    # Station de Casablanca qui se vide sans retour.
    elif city == "Casablanca" and random.random() < 0.15:
        start_station = EMPTYING_STATION
        end_station = random.choice(stations[1:])

    else:
        start_station = random.choice(stations)
        end_station = random.choice(
            [s for s in stations if s != start_station]
        )

    vehicle_type = random.choice(VEHICLE_TYPES)
    status = random.choice(STATUSES)

    # Pannes répétées du même véhicule.
    if index % 100 == 0:
        status = "FAULT"
        vehicle_id = FAULT_VEHICLE_ID
    else:
        vehicle_id = f"V-{vehicle_type[:2]}-{random.randint(1, 300):04d}"

    event = {
        "trip_id": f"T-{uuid.uuid4().hex[:12].upper()}",
        "user_id": f"U-{random.randint(1, 10000):05d}",
        "vehicle_id": vehicle_id,
        "vehicle_type": vehicle_type,
        "start_station": start_station,
        "end_station": end_station if status == "ENDED" else None,
        "city": city,
        "status": status,
        "duration_s": random.randint(180, 3600) if status == "ENDED" else None,
        "distance_km": round(random.uniform(0.5, 15), 2) if status == "ENDED" else None,
        "battery_pct": (
            random.randint(10, 100) if vehicle_type != "BIKE" else None
        ),
        "price_mad": round(random.uniform(5, 50), 2) if status == "ENDED" else None,
        "event_time": iso_timestamp(event_time),
    }

    return event


def generate_file(n, output):
    print(f"Generation de {n} evenements...")

    generated = []

    with open(output, "w", encoding="utf-8") as file:
        for i in range(n):
            # Environ 2 % de doublons : même trip_id et même status.
            if generated and random.random() < 0.02:
                event = random.choice(generated).copy()
            else:
                event = generate_event(i, mode="file")
                generated.append(event)

            file.write(json.dumps(event, ensure_ascii=False) + "\n")

            if (i + 1) % 10000 == 0:
                print(f"{i + 1}/{n} evenements generes")

    print(f"Fichier cree : {output}")
    print(f"Nombre de lignes : {n}")


def produce_to_kafka(rate, bootstrap_server, topic):
    try:
        from kafka import KafkaProducer
    except ImportError:
        print("Erreur : kafka-python n'est pas installe.")
        print("Installe-le avec : python -m pip install kafka-python")
        return

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_server,
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False
        ).encode("utf-8"),
        retries=5,
    )

    print(f"Envoi vers Kafka : {bootstrap_server}")
    print(f"Topic : {topic}")
    print(f"Debit : {rate} evenements/seconde")
    print("Arreter avec CTRL+C.")

    index = 0
    generated = []

    try:
        while True:
            if generated and random.random() < 0.02:
                event = random.choice(generated).copy()
            else:
                event = generate_event(index, mode="kafka")
                generated.append(event)

            producer.send(topic, event)

            index += 1

            if index % 100 == 0:
                producer.flush()
                print(f"{index} evenements envoyes")

            time.sleep(1 / rate)

    except KeyboardInterrupt:
        print("\nArret du producteur Kafka.")

    finally:
        producer.flush()
        producer.close()


def main():
    parser = argparse.ArgumentParser(
        description="Producteur de donnees Pedali"
    )

    parser.add_argument(
        "--mode",
        choices=["file", "kafka"],
        required=True
    )

    parser.add_argument("--n", type=int, default=50000)
    parser.add_argument("--rate", type=float, default=20)
    parser.add_argument(
        "--output",
        default="trips_history.jsonl"
    )
    parser.add_argument(
        "--bootstrap-server",
        default="kafka:9092"
    )
    parser.add_argument("--topic", default="trips")

    args = parser.parse_args()

    if args.mode == "file":
        generate_file(args.n, args.output)

    elif args.mode == "kafka":
        if args.rate <= 0:
            parser.error("--rate doit etre positif")
        produce_to_kafka(
            args.rate,
            args.bootstrap_server,
            args.topic
        )


if __name__ == "__main__":
    main()
