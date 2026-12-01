import os
import time
import threading
import logging
import json
import re
import ipaddress
import socket
from urllib.parse import urlparse, urlencode, urlunparse, parse_qsl
from functools import wraps
from urllib.request import Request, urlopen

import psycopg2
from psycopg2.extras import RealDictCursor, Json
from flask import Flask, jsonify, request, session, send_from_directory, make_response

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")

app = Flask(__name__, static_folder=STATIC_DIR, static_url_path="/static")
app.secret_key = os.environ.get("SECRET_KEY", "CHANGE-ME-BEFORE-DEPLOYMENT")
app.config["MAX_CONTENT_LENGTH"] = 9 * 1024 * 1024
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SECURE=os.environ.get("COOKIE_SECURE", "true").lower() == "true",
    # GitHub Pages e Render são domínios diferentes. O cookie de sessão
    # precisa de SameSite=None e Secure para acompanhar credentials: include.
    SESSION_COOKIE_SAMESITE=os.environ.get("SESSION_COOKIE_SAMESITE", "None"),
    PERMANENT_SESSION_LIFETIME=60 * 60 * 12,
)

# Informe apenas as origens (protocolo + domínio), sem caminhos ou barras finais.
# Exemplo: https://geoagreste.github.io
CORS_ORIGINS = {
    origin.strip().rstrip("/")
    for origin in os.environ.get(
        "CORS_ORIGINS", "https://geoagreste.github.io"
    ).split(",")
    if origin.strip()
}


@app.after_request
def add_cors_headers(response):
    """Libera chamadas do frontend autorizado, inclusive preflight e cookies."""
    origin = request.headers.get("Origin", "").rstrip("/")
    if origin and origin in CORS_ORIGINS:
        response.headers["Access-Control-Allow-Origin"] = origin
        response.headers["Access-Control-Allow-Credentials"] = "true"
        response.headers["Access-Control-Allow-Methods"] = (
            "GET, POST, PUT, PATCH, DELETE, OPTIONS"
        )
        response.headers["Access-Control-Allow-Headers"] = (
            "Content-Type, Authorization, X-Requested-With"
        )
        response.headers["Access-Control-Max-Age"] = "86400"

        # Informa caches/proxies que a resposta varia conforme a origem.
        vary = response.headers.get("Vary")
        if vary:
            values = [item.strip() for item in vary.split(",")]
            if "Origin" not in values:
                response.headers["Vary"] = f"{vary}, Origin"
        else:
            response.headers["Vary"] = "Origin"

    return response


logging.basicConfig(level=logging.INFO)
log = logging.getLogger("commap")
DB_READY = False
DB_INIT_LOCK = threading.Lock()


def db_connect():
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        raise RuntimeError("DATABASE_URL não foi configurada no Render.")
    return psycopg2.connect(database_url, connect_timeout=10)


def init_db():
    global DB_READY
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS commap_bases (
                        id BIGSERIAL PRIMARY KEY,
                        instituicao TEXT NOT NULL,
                        nome_base TEXT NOT NULL,
                        abrangencia JSONB NOT NULL DEFAULT '[]'::jsonb,
                        camadas JSONB NOT NULL DEFAULT '[]'::jsonb,
                        coordenadas JSONB,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)
                cur.execute("CREATE INDEX IF NOT EXISTS idx_commap_bases_nome ON commap_bases (nome_base)")
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS commap_layers (
                        id BIGSERIAL PRIMARY KEY,
                        nome TEXT NOT NULL,
                        tipo TEXT NOT NULL CHECK (tipo IN ('GEOJSON','WMS','WFS','OAM')),
                        url TEXT,
                        nome_camada TEXT,
                        geojson JSONB,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)
                cur.execute("CREATE INDEX IF NOT EXISTS idx_commap_layers_tipo ON commap_layers (tipo)")
    finally:
        conn.close()
    DB_READY = True


@app.before_request
def ensure_database_ready():
    # Preflight CORS não deve depender de uma conexão com o banco.
    if request.method != "OPTIONS" and request.path.startswith("/api/") and not DB_READY:
        with DB_INIT_LOCK:
            if not DB_READY:
                init_db()


def row_to_base(row):
    return {
        "id": row["id"],
        "instituicao": row["instituicao"],
        "nomeBase": row["nome_base"],
        "abrangencia": row["abrangencia"] or [],
        "camadas": row["camadas"] or [],
        "coordenadas": row["coordenadas"],
    }


def fetch_bases():
    conn = db_connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT id, instituicao, nome_base, abrangencia, camadas, coordenadas
                FROM commap_bases ORDER BY id
            """)
            return [row_to_base(row) for row in cur.fetchall()]
    finally:
        conn.close()


def insert_base(cur, base):
    cur.execute("""
        INSERT INTO commap_bases (instituicao, nome_base, abrangencia, camadas, coordenadas)
        VALUES (%s, %s, %s, %s, %s)
        RETURNING id
    """, (
        str(base.get("instituicao", "")).strip(),
        str(base.get("nomeBase", "")).strip(),
        Json(base.get("abrangencia") or []),
        Json(base.get("camadas") or []),
        Json(base.get("coordenadas")) if base.get("coordenadas") is not None else None,
    ))
    return cur.fetchone()[0]



# Camadas geoespaciais compartilhadas: metadados e GeoJSON ficam no Neon.
def layer_to_dict(row):
    return {"id": row["id"], "nome": row["nome"], "tipo": row["tipo"],
            "url": row["url"], "nome_camada": row["nome_camada"],
            "created_at": row["created_at"].isoformat() if row.get("created_at") else None}


@app.get("/api/layers")
def list_layers():
    conn = db_connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT id, nome, tipo, url, nome_camada, created_at FROM commap_layers ORDER BY id DESC")
            return jsonify({"layers": [layer_to_dict(row) for row in cur.fetchall()]})
    finally:
        conn.close()


@app.post("/api/layers")
def create_layer():
    payload = request.get_json(silent=True) or {}
    nome = str(payload.get("nome", "")).strip()
    tipo = str(payload.get("tipo", "")).upper().strip()
    url = str(payload.get("url", "")).strip() or None
    nome_camada = str(payload.get("nome_camada", "")).strip() or None
    if not nome or tipo not in ("WMS", "WFS", "OAM"):
        return jsonify({"error": "Informe nome e tipo WMS, WFS ou OAM."}), 400
    if not url or urlparse(url).scheme not in ("http", "https") or not urlparse(url).netloc:
        return jsonify({"error": "Informe uma URL HTTP/HTTPS válida."}), 400
    if tipo in ("WMS", "WFS") and not nome_camada:
        return jsonify({"error": "Informe o nome técnico da camada (layers/typeName)."}), 400
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO commap_layers (nome, tipo, url, nome_camada)
                               VALUES (%s, %s, %s, %s) RETURNING id""", (nome, tipo, url, nome_camada))
                layer_id = cur.fetchone()[0]
        return jsonify({"status": "ok", "id": layer_id}), 201
    finally:
        conn.close()


@app.post("/api/layers/geojson")
def upload_geojson_layer():
    file = request.files.get("file")
    nome = str(request.form.get("nome", "")).strip()
    if not file or not nome:
        return jsonify({"error": "Selecione um GeoJSON e informe o nome da camada."}), 400
    raw = file.read(8 * 1024 * 1024 + 1)
    if len(raw) > 8 * 1024 * 1024:
        return jsonify({"error": "O GeoJSON ultrapassa o limite de 8 MB."}), 413
    try:
        geojson = json.loads(raw.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return jsonify({"error": "Arquivo GeoJSON inválido. Verifique a estrutura e a codificação UTF-8."}), 400
    if not isinstance(geojson, dict) or geojson.get("type") not in ("FeatureCollection", "Feature", "GeometryCollection", "Point", "MultiPoint", "LineString", "MultiLineString", "Polygon", "MultiPolygon"):
        return jsonify({"error": "O arquivo não contém uma estrutura GeoJSON reconhecida."}), 400
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO commap_layers (nome, tipo, geojson) VALUES (%s, 'GEOJSON', %s) RETURNING id",
                            (nome, Json(geojson)))
                layer_id = cur.fetchone()[0]
        return jsonify({"status": "ok", "id": layer_id}), 201
    finally:
        conn.close()


@app.get("/api/layers/<int:layer_id>/geojson")
def download_geojson_layer(layer_id):
    conn = db_connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT nome, geojson FROM commap_layers WHERE id=%s AND tipo='GEOJSON'", (layer_id,))
            row = cur.fetchone()
            if not row:
                return jsonify({"error": "GeoJSON não encontrado."}), 404
            response = jsonify(row["geojson"])
            safe_name = re.sub(r"[^A-Za-z0-9_-]+", "_", row["nome"]).strip("_") or "camada"
            response.headers["Content-Disposition"] = f'attachment; filename="{safe_name}.geojson"'
            return response
    finally:
        conn.close()


@app.get("/api/layers/<int:layer_id>/data")
def get_geojson_layer(layer_id):
    conn = db_connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT geojson FROM commap_layers WHERE id=%s AND tipo='GEOJSON'", (layer_id,))
            row = cur.fetchone()
            if not row:
                return jsonify({"error": "GeoJSON não encontrado."}), 404
            return jsonify(row["geojson"])
    finally:
        conn.close()


def public_http_url(url):
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError("URL inválida.")
    try:
        addresses = socket.getaddrinfo(parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80))
        for item in addresses:
            ip = ipaddress.ip_address(item[4][0])
            if not ip.is_global:
                raise ValueError("O serviço WFS deve estar hospedado em um endereço público.")
    except socket.gaierror:
        raise ValueError("Não foi possível localizar o servidor WFS informado.")
    return parsed


@app.get("/api/layers/<int:layer_id>/features")
def proxy_wfs_features(layer_id):
    conn = db_connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT url, nome_camada FROM commap_layers WHERE id=%s AND tipo='WFS'", (layer_id,))
            row = cur.fetchone()
    finally:
        conn.close()
    if not row:
        return jsonify({"error": "Camada WFS não encontrada."}), 404
    try:
        parsed = public_http_url(row["url"])
        params = dict(parse_qsl(parsed.query, keep_blank_values=True))
        params.update({"service": "WFS", "version": "2.0.0", "request": "GetFeature",
                       "typeNames": row["nome_camada"], "outputFormat": "application/json", "count": "5000"})
        target = urlunparse(parsed._replace(query=urlencode(params)))
        req = Request(target, headers={"User-Agent": "GeoPortal-Favelas/1.0", "Accept": "application/json"})
        with urlopen(req, timeout=35) as upstream:
            data = json.loads(upstream.read(20 * 1024 * 1024 + 1).decode("utf-8"))
        if not isinstance(data, dict) or data.get("type") not in ("FeatureCollection", "Feature"):
            return jsonify({"error": "O serviço não retornou GeoJSON. Confira a versão e o nome técnico da camada."}), 502
        response = jsonify(data)
        if request.args.get("download") == "1":
            response.headers["Content-Disposition"] = f'attachment; filename="wfs_camada_{layer_id}.geojson"'
        return response
    except Exception as exc:
        log.warning("Falha ao consultar WFS %s: %s", layer_id, exc)
        return jsonify({"error": "Não foi possível consultar o WFS: " + str(exc)}), 502


@app.get("/api/layers/<int:layer_id>/wms")
def proxy_wms_tile(layer_id):
    """Proxy WMS GetMap tiles through Render, avoiding browser CORS/mixed content.

    The upstream URL is validated as a public HTTP(S) endpoint. The saved layer
    name is authoritative; tile geometry/size/CRS parameters come from Leaflet.
    """
    conn = db_connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT url, nome_camada FROM commap_layers WHERE id=%s AND tipo='WMS'", (layer_id,))
            row = cur.fetchone()
    finally:
        conn.close()
    if not row:
        return jsonify({"error": "Camada WMS não encontrada."}), 404
    try:
        parsed = public_http_url(row["url"])
        params = dict(parse_qsl(parsed.query, keep_blank_values=True))
        # Forward only standard WMS image request parameters from Leaflet.
        allowed = {"service", "request", "version", "layers", "styles", "format",
                   "transparent", "width", "height", "bbox", "srs", "crs", "exceptions", "time"}
        for key, value in request.args.items():
            if key.lower() in allowed:
                params[key] = value
        params.update({"service": "WMS", "request": "GetMap", "layers": row["nome_camada"],
                       "format": request.args.get("format", "image/png"),
                       "transparent": request.args.get("transparent", "true")})
        params.setdefault("version", "1.1.1")
        target = urlunparse(parsed._replace(query=urlencode(params)))
        req = Request(target, headers={"User-Agent": "GeoPortal-Favelas/1.1", "Accept": "image/png,image/jpeg,*/*"})
        with urlopen(req, timeout=30) as upstream:
            content_type = upstream.headers.get("Content-Type", "image/png")
            payload = upstream.read(8 * 1024 * 1024 + 1)
            if len(payload) > 8 * 1024 * 1024:
                return jsonify({"error": "Resposta WMS excedeu 8 MB."}), 502
        if not content_type.lower().startswith("image/"):
            preview = payload[:1200].decode("utf-8", errors="replace")
            log.warning("WMS %s retornou conteúdo não-imagem: %s", layer_id, preview)
            return jsonify({"error": "O servidor WMS não retornou uma imagem. Verifique GetCapabilities, nome da camada e disponibilidade do serviço."}), 502
        response = make_response(payload)
        response.headers["Content-Type"] = content_type
        response.headers["Cache-Control"] = "public, max-age=300"
        return response
    except Exception as exc:
        log.warning("Falha no proxy WMS %s: %s", layer_id, exc)
        return jsonify({"error": "Não foi possível obter imagem do WMS: " + str(exc)}), 502


def admin_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not session.get("is_admin"):
            return jsonify({"error": "Acesso administrativo necessário."}), 401
        return fn(*args, **kwargs)
    return wrapper


@app.get("/")
def index():
    return send_from_directory(BASE_DIR, "index.html")


@app.get("/healthz")
def healthz():
    return jsonify({"status": "ok", "service": "ComMap-TEC"}), 200


@app.get("/api/health")
def api_health():
    conn = db_connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
        return jsonify({"status": "ok", "database": "Neon PostgreSQL conectado"}), 200
    finally:
        conn.close()


@app.get("/api/bases")
def list_bases():
    return jsonify({"bases": fetch_bases()})


@app.post("/api/bases/bootstrap")
def bootstrap_bases():
    payload = request.get_json(silent=True) or {}
    bases = payload.get("bases")
    if not isinstance(bases, list):
        return jsonify({"error": "Envie uma lista de bases."}), 400
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM commap_bases")
                count = cur.fetchone()[0]
                if count == 0:
                    for base in bases:
                        if isinstance(base, dict) and base.get("nomeBase") and base.get("instituicao"):
                            insert_base(cur, base)
        return jsonify({"status": "ok", "message": "Carga inicial verificada."})
    finally:
        conn.close()


@app.post("/api/bases/user")
def create_user_base():
    base = request.get_json(silent=True) or {}
    if not base.get("instituicao") or not base.get("nomeBase") or not isinstance(base.get("camadas"), list):
        return jsonify({"error": "Dados incompletos para cadastrar a base."}), 400
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                new_id = insert_base(cur, base)
        return jsonify({"status": "ok", "id": new_id}), 201
    finally:
        conn.close()


@app.post("/api/bases")
@admin_required
def create_base():
    base = request.get_json(silent=True) or {}
    if not base.get("instituicao") or not base.get("nomeBase") or not isinstance(base.get("camadas"), list):
        return jsonify({"error": "Preencha instituição, nome e camadas."}), 400
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                new_id = insert_base(cur, base)
        return jsonify({"status": "ok", "id": new_id}), 201
    finally:
        conn.close()


@app.put("/api/bases/<int:base_id>")
@admin_required
def update_base(base_id):
    base = request.get_json(silent=True) or {}
    if not base.get("instituicao") or not base.get("nomeBase") or not isinstance(base.get("camadas"), list):
        return jsonify({"error": "Dados incompletos para atualização."}), 400
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE commap_bases
                    SET instituicao=%s, nome_base=%s, abrangencia=%s, camadas=%s,
                        coordenadas=%s, updated_at=NOW()
                    WHERE id=%s
                """, (
                    base["instituicao"].strip(), base["nomeBase"].strip(),
                    Json(base.get("abrangencia") or []), Json(base["camadas"]),
                    Json(base.get("coordenadas")) if base.get("coordenadas") is not None else None,
                    base_id
                ))
                if cur.rowcount == 0:
                    return jsonify({"error": "Base não encontrada."}), 404
        return jsonify({"status": "ok"})
    finally:
        conn.close()


@app.delete("/api/bases/<int:base_id>")
@admin_required
def delete_base(base_id):
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM commap_bases WHERE id=%s", (base_id,))
                if cur.rowcount == 0:
                    return jsonify({"error": "Base não encontrada."}), 404
        return jsonify({"status": "ok"})
    finally:
        conn.close()


@app.post("/api/admin/login")
def admin_login():
    payload = request.get_json(silent=True) or {}
    expected_user = os.environ.get("ADMIN_USERNAME", "")
    expected_password = os.environ.get("ADMIN_PASSWORD", "")
    if not expected_user or not expected_password:
        return jsonify({"error": "Configure ADMIN_USERNAME e ADMIN_PASSWORD no Render."}), 503
    if payload.get("username") == expected_user and payload.get("password") == expected_password:
        session.clear()
        session["is_admin"] = True
        session.permanent = True
        return jsonify({"status": "ok"})
    return jsonify({"error": "Usuário ou senha incorretos."}), 401


@app.post("/api/admin/logout")
def admin_logout():
    session.clear()
    return jsonify({"status": "ok"})


def keep_alive_worker():
    # Um único worker Gunicorn é recomendado para evitar threads duplicadas.
    db_enabled = os.environ.get("KEEP_ALIVE_DB_ENABLED", "true").lower() == "true"
    db_interval = max(60, int(os.environ.get("KEEP_ALIVE_DB_INTERVAL", "250")))
    render_enabled = os.environ.get("KEEP_ALIVE_ENABLED", "true").lower() == "true"
    render_interval = max(60, int(os.environ.get("KEEP_ALIVE_INTERVAL", "450")))
    render_timeout = max(5, int(os.environ.get("KEEP_ALIVE_TIMEOUT", "15")))
    keep_url = os.environ.get("KEEP_ALIVE_URL", "").strip()
    next_db = time.monotonic() + 20
    next_render = time.monotonic() + 30

    while True:
        now = time.monotonic()
        if db_enabled and now >= next_db:
            try:
                conn = db_connect()
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    cur.fetchone()
                conn.close()
                log.info("Keep Alive Neon: consulta SELECT 1 concluída.")
            except Exception:
                log.exception("Keep Alive Neon falhou.")
            next_db = time.monotonic() + db_interval

        if render_enabled and keep_url and now >= next_render:
            try:
                req = Request(keep_url, headers={"User-Agent": "ComMap-KeepAlive/1.0"})
                with urlopen(req, timeout=render_timeout) as response:
                    log.info("Keep Alive Render: HTTP %s", response.status)
            except Exception:
                log.exception("Keep Alive Render falhou.")
            next_render = time.monotonic() + render_interval
        time.sleep(5)


def start_keep_alive():
    if os.environ.get("WERKZEUG_RUN_MAIN") == "true" or not app.debug:
        if not getattr(app, "_keep_alive_started", False):
            app._keep_alive_started = True
            thread = threading.Thread(target=keep_alive_worker, name="commap-keepalive", daemon=True)
            thread.start()


try:
    init_db()
except Exception:
    log.exception("Banco não inicializado durante importação. O Render tentará novamente nas requisições.")

start_keep_alive()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "5000")))
