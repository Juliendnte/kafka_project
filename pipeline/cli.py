"""Outils en ligne de commande.

    python -m pipeline.cli run --lookback-hours 24 [--inject-invalid-ratio 0.1] [--simulate-api-outage]
        exécute tout le pipeline sans Airflow (debug / démo rapide)
    python -m pipeline.cli trace <correlation_id>
        suit le parcours d'un message (stockage ou DLQ)
    python -m pipeline.cli report [--fuel GAZOLE] [--top 10]
        répond à la question métier : stations les moins chères, prix moyens par ville
    python -m pipeline.cli runs [--last 5]
        historique des exécutions : statut, volumes, alertes
    python -m pipeline.cli alerts [--last 20]
        alertes actives + historique des notifications (envoyées, dédupliquées, résolues)
    python -m pipeline.cli alert-test
        envoie un message de test sur les canaux configurés (Teams, Slack, email)
    python -m pipeline.cli health
        vérifie fraîcheur, lag et DLQ comme le DAG de monitoring (sans notifier)
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone

from pipeline import storage


def cmd_run(args: argparse.Namespace) -> None:
    from pipeline.kafka_io import ensure_topics
    from pipeline.steps import extract_to_kafka, load_to_storage, monitor, validate_and_route

    end = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    start = end - timedelta(hours=args.lookback_hours)
    run_id = args.run_id or f"cli__{end:%Y-%m-%dT%H:%M}"
    window = {"start": start.strftime("%Y-%m-%dT%H:%M:%SZ"), "end": end.strftime("%Y-%m-%dT%H:%M:%SZ")}
    ensure_topics()
    try:
        e = extract_to_kafka(start, end, run_id, simulate_api_outage=args.simulate_api_outage,
                             inject_invalid_ratio=args.inject_invalid_ratio)
    except Exception as exc:  # noqa: BLE001
        print(f"\nÉCHEC extraction ({type(exc).__name__}) : {exc}")
        raise SystemExit(1) from exc
    v = validate_and_route(run_id)
    lo = load_to_storage(run_id)
    report = monitor(run_id, window, e, v, lo)
    print("\n=== Résumé ===")
    print(json.dumps({"status": report["status"], "alerts": report["alerts"],
                      **{k: report["metrics"][k] for k in (
                          "extracted_records", "observations", "valid", "invalid", "dlq_rate",
                          "duplicates_in_run", "inserted", "duplicates_ignored", "freshness_minutes",
                          "consumer_lag", "partition_distribution")}},
                     indent=2, ensure_ascii=False))


def cmd_trace(args: argparse.Namespace) -> None:
    with storage.connect() as conn:
        obs = conn.execute(
            "SELECT station_id, fuel_type, price_eur, price_updated_at, run_id, loaded_at, "
            "kafka_partition, kafka_offset FROM price_observations WHERE correlation_id = ?",
            (args.correlation_id,)).fetchall()
        rej = conn.execute(
            "SELECT stage, error_type, errors, source_topic, source_partition, source_offset, "
            "failed_at, run_id FROM rejected_messages WHERE correlation_id = ?",
            (args.correlation_id,)).fetchall()
    print(f"correlation_id = {args.correlation_id}")
    print(f"\n{len(obs)} observation(s) chargée(s) :")
    for r in obs:
        print("  ", dict(r))
    print(f"\n{len(rej)} rejet(s) en DLQ :")
    for r in rej:
        d = dict(r)
        d["errors"] = json.loads(d["errors"])
        print("  ", json.dumps(d, ensure_ascii=False))
    print("\nLogs (rejets et erreurs sont loggés avec leur correlation_id) :\n"
          f"  grep -r {args.correlation_id} airflow/logs/")


def cmd_report(args: argparse.Namespace) -> None:
    with storage.connect() as conn:
        print(f"Top {args.top} des stations les moins chères ({args.fuel}, dernier prix connu) :")
        rows = conn.execute(
            """SELECT station_id, city, address, price_eur, price_updated_at
               FROM v_latest_prices WHERE fuel_type = ?
               ORDER BY price_eur ASC, price_updated_at DESC LIMIT ?""",
            (args.fuel, args.top)).fetchall()
        for r in rows:
            print(f"  {r['price_eur']:.3f} €  {r['city']:<25} {r['address'] or '':<40} "
                  f"(station {r['station_id']}, maj {r['price_updated_at']})")

        print(f"\nPrix moyen {args.fuel} par ville (villes avec >= 3 stations) :")
        rows = conn.execute(
            """SELECT city, COUNT(*) n, ROUND(AVG(price_eur), 3) avg_p, MIN(price_eur) min_p,
                      MAX(price_eur) max_p
               FROM v_latest_prices WHERE fuel_type = ?
               GROUP BY city HAVING n >= 3 ORDER BY avg_p LIMIT ?""",
            (args.fuel, args.top)).fetchall()
        for r in rows:
            print(f"  {r['city']:<25} {r['n']:>3} stations  moy {r['avg_p']:.3f}  "
                  f"min {r['min_p']:.3f}  max {r['max_p']:.3f}")

        print("\nNombre de changements de prix observés par carburant :")
        for r in conn.execute(
                "SELECT fuel_type, COUNT(*) n, COUNT(DISTINCT station_id) s FROM price_observations "
                "GROUP BY fuel_type ORDER BY n DESC"):
            print(f"  {r['fuel_type']:<7} {r['n']:>6} observations sur {r['s']} stations")


def cmd_runs(args: argparse.Namespace) -> None:
    with storage.connect() as conn:
        for r in conn.execute("SELECT * FROM pipeline_runs ORDER BY updated_at DESC LIMIT ?", (args.last,)):
            m, alerts = json.loads(r["metrics"]), json.loads(r["alerts"])
            print(f"{r['updated_at']}  {r['status']:<8} {r['run_id']}")
            print(f"    fenêtre {r['window_start']} -> {r['window_end']} | extraits {m['extracted_records']}"
                  f" | valides {m['valid']} | rejetés {m['invalid']} (taux {m['dlq_rate']})"
                  f" | insérés {m['inserted']} | doublons ignorés {m['duplicates_ignored']}"
                  f" | fraîcheur {m['freshness_minutes']} min")
            for a in alerts:
                print(f"    [{a['severity'].upper()}] {a['name']} = {a['value']} (seuil {a['threshold']}) : {a['message']}")


def cmd_alerts(args: argparse.Namespace) -> None:
    with storage.connect() as conn:
        firing = conn.execute("SELECT * FROM alert_state WHERE status='firing' ORDER BY severity, first_seen").fetchall()
        print(f"{len(firing)} alerte(s) active(s) :")
        for r in firing:
            print(f"  [{r['severity'].upper():<8}] {r['fingerprint']:<40} depuis {r['first_seen']}"
                  f"  notifiée {r['notify_count']}x  ({r['source']}) {r['message']}")
        print(f"\n{args.last} dernières décisions :")
        for r in conn.execute("SELECT * FROM alert_events ORDER BY id DESC LIMIT ?", (args.last,)):
            ch = json.loads(r["channels"]) if r["channels"] else {}
            channels = " ".join(f"{k}={v}" for k, v in ch.items())
            print(f"  {r['ts']}  {r['action']:<10} {r['severity']:<8} {r['fingerprint']:<40} {channels}")


def cmd_alert_test(_args: argparse.Namespace) -> None:
    from pipeline.notifier import Notifier

    notifier = Notifier()
    print("Canaux configurés :", [c.name for c in notifier.channels])
    print(json.dumps(notifier.send_test(), indent=2, ensure_ascii=False))


def cmd_health(_args: argparse.Namespace) -> None:
    from pipeline.steps import check_health

    report = check_health(notify=False)
    print(json.dumps({"status": report["status"], "health": report["health"],
                      "alerts": [{k: a[k] for k in ("severity", "fingerprint", "message")}
                                 for a in report["alerts"]]}, indent=2, ensure_ascii=False))


def main() -> None:
    ap = argparse.ArgumentParser(prog="pipeline.cli")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run")
    p.add_argument("--lookback-hours", type=float, default=6)
    p.add_argument("--run-id")
    p.add_argument("--inject-invalid-ratio", type=float, default=0.0)
    p.add_argument("--simulate-api-outage", action="store_true")
    p.set_defaults(func=cmd_run)
    p = sub.add_parser("trace")
    p.add_argument("correlation_id")
    p.set_defaults(func=cmd_trace)
    p = sub.add_parser("report")
    p.add_argument("--fuel", default="GAZOLE", choices=["GAZOLE", "SP95", "SP98", "E10", "E85", "GPLC"])
    p.add_argument("--top", type=int, default=10)
    p.set_defaults(func=cmd_report)
    p = sub.add_parser("runs")
    p.add_argument("--last", type=int, default=5)
    p.set_defaults(func=cmd_runs)
    p = sub.add_parser("alerts")
    p.add_argument("--last", type=int, default=20)
    p.set_defaults(func=cmd_alerts)
    sub.add_parser("alert-test").set_defaults(func=cmd_alert_test)
    sub.add_parser("health").set_defaults(func=cmd_health)
    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
