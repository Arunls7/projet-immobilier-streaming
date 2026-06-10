"""
================================================================================
 DASHBOARD DE VISUALISATION DYNAMIQUE — Graphe de connexions immobilier
================================================================================
Serveur HTTP léger (librairie standard uniquement) qui :
  - sert une page HTML affichant le GRAPHE DE CONNEXIONS (vis-network, via CDN) ;
  - expose un endpoint /api/graph renvoyant l'état courant (vertices/edges/
    metrics) matérialisé par le pipeline Spark.

La page se rafraîchit automatiquement toutes les REFRESH_SECONDS secondes,
reflétant l'évolution des degrés des nœuds et les nouvelles connexions.

Sommets colorés par type : Utilisateur (U), Vendeur (S), Bien (P).

Lancement :
    python dashboard.py
Puis ouvrir http://127.0.0.1:8080
================================================================================
"""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import config


def _read_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return default


PAGE = """<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="utf-8">
<title>Graphe Immobilier — Streaming temps réel</title>
<script src="https://cdnjs.cloudflare.com/ajax/libs/vis-network/9.1.6/dist/vis-network.min.js"></script>
<style>
  :root { color-scheme: dark; }
  * { box-sizing: border-box; }
  body { margin:0; font-family: -apple-system, Segoe UI, Roboto, sans-serif;
         background:#0f1420; color:#e7ecf5; }
  header { padding:14px 22px; background:#161d2e; border-bottom:1px solid #243049;
           display:flex; align-items:center; gap:18px; flex-wrap:wrap; }
  header h1 { font-size:17px; margin:0; font-weight:650; }
  .pill { font-size:12px; color:#9fb0cc; }
  .kpis { display:flex; gap:10px; margin-left:auto; flex-wrap:wrap; }
  .kpi { background:#1d2740; border:1px solid #2c3a59; border-radius:10px;
         padding:8px 14px; min-width:96px; }
  .kpi .v { font-size:20px; font-weight:700; }
  .kpi .l { font-size:11px; color:#9fb0cc; text-transform:uppercase;
            letter-spacing:.04em; }
  #wrap { display:flex; height:calc(100vh - 66px); }
  #graph { flex:1; }
  aside { width:300px; background:#131a2a; border-left:1px solid #243049;
          padding:16px; overflow:auto; }
  aside h2 { font-size:13px; text-transform:uppercase; letter-spacing:.05em;
             color:#9fb0cc; margin:18px 0 8px; }
  .legend div { display:flex; align-items:center; gap:8px; font-size:13px;
                margin:6px 0; }
  .dot { width:14px; height:14px; border-radius:50%; display:inline-block; }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  td { padding:4px 2px; border-bottom:1px solid #20293f; }
  td.r { text-align:right; color:#8fd6a0; font-variant-numeric:tabular-nums; }
  .rel { font-size:12px; margin:4px 0; display:flex; justify-content:space-between; }
  .rel b { color:#ffd479; }
  #status { font-size:12px; color:#6f7f9c; }
</style>
</head>
<body>
<header>
  <h1>🏠 Graphe d'interactions immobilières</h1>
  <span class="pill">rafraîchissement auto · __REFRESH__s</span>
  <div class="kpis">
    <div class="kpi"><div class="v" id="k_nodes">–</div><div class="l">Sommets</div></div>
    <div class="kpi"><div class="v" id="k_edges">–</div><div class="l">Arêtes</div></div>
    <div class="kpi"><div class="v" id="k_batch">–</div><div class="l">Batch #</div></div>
    <div class="kpi"><div class="v" id="k_cc">–</div><div class="l">Composants</div></div>
  </div>
</header>
<div id="wrap">
  <div id="graph"></div>
  <aside>
    <h2>Légende</h2>
    <div class="legend">
      <div><span class="dot" style="background:#4f9dff"></span> Utilisateur (U)</div>
      <div><span class="dot" style="background:#ff7a59"></span> Vendeur (S)</div>
      <div><span class="dot" style="background:#54d186"></span> Bien immobilier (P)</div>
    </div>
    <h2>Volumes par relation</h2>
    <div id="rels"></div>
    <h2>Top sommets (degré)</h2>
    <table id="topdeg"><tbody></tbody></table>
    <h2>État</h2>
    <div id="status">en attente de données…</div>
  </aside>
</div>
<script>
const REFRESH = __REFRESH__ * 1000;
const COLORS = { U:"#4f9dff", S:"#ff7a59", P:"#54d186" };
const nodes = new vis.DataSet();
const edges = new vis.DataSet();
const network = new vis.Network(document.getElementById("graph"),
  { nodes, edges },
  { nodes:{ shape:"dot", size:14, font:{ color:"#cdd8ec", size:11 } },
    edges:{ arrows:"to", color:{ color:"#3a4a6a", opacity:0.5 },
            smooth:{ type:"continuous" }, font:{ size:9, color:"#7f8db0" } },
    physics:{ stabilization:false, barnesHut:{ gravitationalConstant:-8000,
              springLength:120, springConstant:0.04 } },
    interaction:{ hover:true, tooltipDelay:120 } });

function fmt(n){ return (n==null) ? "–" : n.toLocaleString("fr-FR"); }

async function refresh(){
  try {
    const r = await fetch("/api/graph?_=" + Date.now());
    const g = await r.json();
    const m = g.metrics || {};

    document.getElementById("k_nodes").textContent = fmt(m.n_vertices);
    document.getElementById("k_edges").textContent = fmt(m.n_edges);
    document.getElementById("k_batch").textContent = fmt(m.batch_id);
    document.getElementById("k_cc").textContent = fmt(m.n_connected_components);

    // Sommets
    const seen = new Set();
    (g.vertices||[]).forEach(v=>{
      seen.add(v.id);
      const item = { id:v.id, label:v.label, color:COLORS[v.type]||"#888",
                     title:`${v.id} (${v.type})` };
      nodes.update(item);
    });
    nodes.getIds().forEach(id=>{ if(!seen.has(id)) nodes.remove(id); });

    // Arêtes
    const ekeys = new Set();
    (g.edges||[]).forEach(e=>{
      const id = e.src+"|"+e.dst+"|"+e.relationship;
      ekeys.add(id);
      edges.update({ id, from:e.src, to:e.dst, label:e.relationship,
                     value:e.weight, title:`${e.relationship} (poids ${e.weight})` });
    });
    edges.getIds().forEach(id=>{ if(!ekeys.has(id)) edges.remove(id); });

    // Volumes par relation
    const rc = m.relationship_counts || {};
    document.getElementById("rels").innerHTML =
      Object.keys(rc).sort().map(k=>`<div class="rel"><span>${k}</span><b>${fmt(rc[k])}</b></div>`).join("")
      || "<div class='rel'>—</div>";

    // Top degré
    const rows = (m.top_degree||[]).map(d=>`<tr><td>${d.id}</td><td class="r">${d.degree}</td></tr>`).join("");
    document.getElementById("topdeg").querySelector("tbody").innerHTML = rows || "<tr><td>—</td></tr>";

    document.getElementById("status").textContent =
      `OK · moteur=${m.engine||"?"} · ${new Date().toLocaleTimeString("fr-FR")}`;
  } catch(err){
    document.getElementById("status").textContent = "en attente du pipeline Spark…";
  }
}
refresh();
setInterval(refresh, REFRESH);
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):  # silence les logs HTTP
        pass

    def _send(self, body, content_type="application/json"):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", content_type + "; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.startswith("/api/graph"):
            payload = {
                "vertices": _read_json(config.VERTICES_FILE, []),
                "edges": _read_json(config.EDGES_FILE, []),
                "metrics": _read_json(config.METRICS_FILE, {}),
            }
            self._send(json.dumps(payload), "application/json")
        else:
            self._send(PAGE.replace("__REFRESH__", str(config.REFRESH_SECONDS)),
                       "text/html")


def main():
    os.makedirs(config.GRAPH_STATE_DIR, exist_ok=True)
    srv = ThreadingHTTPServer((config.DASHBOARD_HOST, config.DASHBOARD_PORT), Handler)
    url = f"http://{config.DASHBOARD_HOST}:{config.DASHBOARD_PORT}"
    print("=" * 70)
    print(" DASHBOARD GRAPHE IMMOBILIER")
    print(f"  Ouvrez votre navigateur sur : {url}")
    print(f"  Rafraîchissement : toutes les {config.REFRESH_SECONDS}s")
    print("  Ctrl+C pour arrêter.")
    print("=" * 70)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\nArrêt du dashboard.")
        srv.shutdown()


if __name__ == "__main__":
    main()
