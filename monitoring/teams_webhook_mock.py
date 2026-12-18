"""Faux webhook Microsoft Teams (Workflows) pour la démo et les tests locaux.

Accepte exactement la requête envoyée au vrai webhook Teams :
    POST /webhook   {"type": "message", "attachments": [{"contentType":
                     "application/vnd.microsoft.card.adaptive", "content": {AdaptiveCard}}]}
et répond 202 Accepted (comme Power Automate). Les cartes reçues sont affichées sur
http://localhost:8099 (rafraîchissement automatique) et listées en JSON sur /messages.

Bibliothèque standard uniquement :  python monitoring/teams_webhook_mock.py [port]
Pour tester une panne du canal :     POST /fail?count=3  -> les 3 prochains appels répondent 503.
"""
from __future__ import annotations

import html
import json
import sys
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MESSAGES: list[dict] = []
LOCK = threading.Lock()
FAIL_NEXT = {"count": 0}
COLORS = {"Attention": "#c4314b", "Warning": "#c19c00", "Good": "#237b4b", "Accent": "#5b5fc7"}


STYLES = {"attention": "#fde7e9", "warning": "#fff4ce", "good": "#dff6dd", "accent": "#e8ebfa"}
BORDERS = {"attention": "#c4314b", "warning": "#c19c00", "good": "#237b4b", "accent": "#5b5fc7"}


def render_blocks(blocks: list[dict]) -> str:
    parts = []
    for block in blocks:
        sep = "border-top:1px solid #e1e1e1;padding-top:8px;margin-top:10px;" if block.get("separator") else ""
        if block.get("type") == "Container":
            st = block.get("style", "default")
            parts.append(f'<div style="{sep}background:{STYLES.get(st, "#fff")};border-left:4px solid '
                         f'{BORDERS.get(st, "#ccc")};padding:10px 12px;margin:-12px -16px 10px">'
                         f'{render_blocks(block.get("items", []))}</div>')
        elif block.get("type") == "TextBlock":
            style = [sep]
            if block.get("weight") == "Bolder":
                style.append("font-weight:600")
            if block.get("size") == "Large":
                style.append("font-size:1.15em")
            if block.get("size") == "Small" or block.get("isSubtle"):
                style.append("color:#666;font-size:.85em")
            if block.get("color") in COLORS:
                style.append(f"color:{COLORS[block['color']]}")
            if block.get("fontType") == "Monospace":
                style.append("font-family:monospace;white-space:pre-wrap;background:#f6f6f6;padding:4px 6px")
            text = html.escape(block.get("text", "")).replace("\n", "<br>")
            parts.append(f'<div style="{";".join(style)};margin:4px 0">{text}</div>')
        elif block.get("type") == "FactSet":
            rows = "".join(f"<tr><th>{html.escape(f['title'])}</th><td>{html.escape(str(f['value']))}</td></tr>"
                           for f in block.get("facts", []))
            parts.append(f"<table>{rows}</table>")
    return "".join(parts)


def render_card(card: dict) -> str:
    out = render_blocks(card.get("body", []))
    buttons = "".join(f'<a class="btn" href="{html.escape(a.get("url", "#"))}" target="_blank">'
                      f'{html.escape(a.get("title", ""))}</a>' for a in card.get("actions", []))
    return out + (f'<div class="actions">{buttons}</div>' if buttons else "")


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: str, ctype: str = "application/json") -> None:
        data = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", f"{ctype}; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self) -> None:  # noqa: N802
        if self.path.startswith("/fail"):
            count = int(self.path.split("count=")[-1]) if "count=" in self.path else 1
            FAIL_NEXT["count"] = count
            return self._send(200, json.dumps({"fail_next": count}))
        if self.path != "/webhook":
            return self._send(404, '{"error": "not found"}')
        if FAIL_NEXT["count"] > 0:
            FAIL_NEXT["count"] -= 1
            return self._send(503, '{"error": "simulated outage"}')
        try:
            payload = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
            card = payload["attachments"][0]["content"]
            assert payload["type"] == "message" and card["type"] == "AdaptiveCard"
        except (ValueError, KeyError, IndexError, AssertionError) as exc:
            return self._send(400, json.dumps({"error": f"payload Teams invalide : {exc}"}))
        with LOCK:
            MESSAGES.append({"received_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                             "card": card})
        print(json.dumps({"event": "teams_message_received", "title": (card["body"][0].get("items") or [card["body"][0]])[0].get("text")},
                         ensure_ascii=False), flush=True)
        self._send(202, "")

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/messages":
            with LOCK:
                return self._send(200, json.dumps(MESSAGES, ensure_ascii=False))
        if self.path == "/health":
            return self._send(200, '{"status": "ok"}')
        with LOCK:
            cards = "".join(f'<div class="card"><div class="ts">{m["received_at"]}</div>{render_card(m["card"])}</div>'
                            for m in reversed(MESSAGES))
        page = f"""<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8">
<meta http-equiv="refresh" content="5"><title>Teams (simulé) · #alertes-pipeline</title>
<style>body{{font-family:system-ui,sans-serif;background:#f5f5f5;max-width:820px;margin:24px auto;padding:0 16px}}
h1{{font-size:1.2em}} .card{{background:#fff;border-left:4px solid #5b5fc7;border-radius:6px;padding:12px 16px;
margin:12px 0;box-shadow:0 1px 3px #0002}} .ts{{color:#888;font-size:.8em}} table{{border-collapse:collapse;margin:6px 0}}
th{{text-align:left;padding:2px 12px 2px 0;color:#555;font-weight:500;vertical-align:top;white-space:nowrap}}
td{{padding:2px 0;word-break:break-word}} .actions{{margin-top:10px;display:flex;gap:8px;flex-wrap:wrap}}
.btn{{border:1px solid #c8c8c8;border-radius:4px;padding:5px 12px;text-decoration:none;color:#242424;font-size:.9em}}
.card{{overflow:hidden}}</style></head>
<body><h1>Teams (simulé) · canal #alertes-pipeline · {len(MESSAGES)} message(s)</h1>
{cards or "<p>Aucune alerte reçue pour l'instant.</p>"}</body></html>"""
        self._send(200, page, "text/html")

    def log_message(self, *_args) -> None:
        pass


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8099
    print(f"Teams mock sur http://0.0.0.0:{port} (POST /webhook)", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
