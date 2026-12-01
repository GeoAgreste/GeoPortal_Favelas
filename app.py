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
from werkzeug.security import generate_password_hash, check_password_hash

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")

app = Flask(__name__, static_folder=STATIC_DIR, static_url_path="/static")
app.secret_key = os.environ.get("SECRET_KEY", "CHANGE-ME-BEFORE-DEPLOYMENT")
app.config["MAX_CONTENT_LENGTH"] = 30 * 1024 * 1024
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SECURE=os.environ.get("COOKIE_SECURE", "true").lower() == "true",
    SESSION_COOKIE_SAMESITE=os.environ.get("SESSION_COOKIE_SAMESITE", "None"),
    PERMANENT_SESSION_LIFETIME=60 * 60 * 12,
)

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
    """Cria as tabelas e aplica migrações sem apagar os dados existentes."""
    global DB_READY
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS commap_users (
                        id BIGSERIAL PRIMARY KEY,
                        nome TEXT NOT NULL,
                        cpf TEXT NOT NULL UNIQUE,
                        email TEXT NOT NULL UNIQUE,
                        endereco TEXT NOT NULL,
                        password_hash TEXT NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)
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
                cur.execute("ALTER TABLE commap_bases ADD COLUMN IF NOT EXISTS owner_user_id BIGINT REFERENCES commap_users(id) ON DELETE SET NULL")
                cur.execute("CREATE INDEX IF NOT EXISTS idx_commap_bases_nome ON commap_bases (nome_base)")
                cur.execute("CREATE INDEX IF NOT EXISTS idx_commap_bases_owner ON commap_bases (owner_user_id)")
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS commap_layers (
                        id BIGSERIAL PRIMARY KEY,
                        nome TEXT NOT NULL,
                        tipo TEXT NOT NULL,
                        url TEXT,
                        nome_camada TEXT,
                        geojson JSONB,
                        arquivo_zip BYTEA,
                        nome_arquivo TEXT,
                        abrangencia JSONB NOT NULL DEFAULT '[]'::jsonb,
                        owner_user_id BIGINT REFERENCES commap_users(id) ON DELETE SET NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)
                cur.execute("ALTER TABLE commap_layers DROP CONSTRAINT IF EXISTS commap_layers_tipo_check")
                cur.execute("ALTER TABLE commap_layers ADD CONSTRAINT commap_layers_tipo_check CHECK (tipo IN ('GEOJSON','SHPZIP','WMS','WFS','TMS','WMTS','XYZ','OAM','ORTOFOTO'))")
                cur.execute("ALTER TABLE commap_layers ADD COLUMN IF NOT EXISTS arquivo_zip BYTEA")
                cur.execute("ALTER TABLE commap_layers ADD COLUMN IF NOT EXISTS nome_arquivo TEXT")
                cur.execute("ALTER TABLE commap_layers ADD COLUMN IF NOT EXISTS abrangencia JSONB NOT NULL DEFAULT '[]'::jsonb")
                cur.execute("ALTER TABLE commap_layers ADD COLUMN IF NOT EXISTS owner_user_id BIGINT REFERENCES commap_users(id) ON DELETE SET NULL")
                cur.execute("ALTER TABLE commap_layers ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()")
                cur.execute("CREATE INDEX IF NOT EXISTS idx_commap_layers_tipo ON commap_layers (tipo)")
                cur.execute("CREATE INDEX IF NOT EXISTS idx_commap_layers_owner ON commap_layers (owner_user_id)")
    finally:
        conn.close()
    DB_READY = True


@app.before_request
def ensure_database_ready():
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
        "owner_user_id": row.get("owner_user_id"),
    }


def fetch_bases():
    conn = db_connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT id, instituicao, nome_base, abrangencia, camadas, coordenadas, owner_user_id
                FROM commap_bases ORDER BY id
            """)
            return [row_to_base(row) for row in cur.fetchall()]
    finally:
        conn.close()


def insert_base(cur, base, owner_user_id=None):
    cur.execute("""
        INSERT INTO commap_bases (instituicao, nome_base, abrangencia, camadas, coordenadas, owner_user_id)
        VALUES (%s, %s, %s, %s, %s, %s)
        RETURNING id
    """, (
        str(base.get("instituicao", "")).strip(),
        str(base.get("nomeBase", "")).strip(),
        Json(base.get("abrangencia") or []),
        Json(base.get("camadas") or []),
        Json(base.get("coordenadas")) if base.get("coordenadas") is not None else None,
        owner_user_id
    ))
    return cur.fetchone()[0]


def layer_to_dict(row, current_user_id=None, is_admin=False):
    owner_id = row.get("owner_user_id")
    return {
        "id": row["id"], "nome": row["nome"], "tipo": row["tipo"],
        "url": row.get("url"), "nome_camada": row.get("nome_camada"),
        "abrangencia": row.get("abrangencia") or [],
        "nome_arquivo": row.get("nome_arquivo"),
        "owner_user_id": owner_id,
        "can_edit": bool(is_admin or (current_user_id and owner_id == current_user_id)),
        "created_at": row["created_at"].isoformat() if row.get("created_at") else None,
    }


def current_user():
    user_id = session.get("user_id")
    if not user_id:
        return None
    conn = db_connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT id, nome, cpf, email, endereco, created_at FROM commap_users WHERE id=%s", (user_id,))
            row = cur.fetchone()
            return dict(row) if row else None
    finally:
        conn.close()


def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not session.get("user_id") and not session.get("is_admin"):
            return jsonify({"error": "Faça login para continuar."}), 401
        return fn(*args, **kwargs)
    return wrapper


def can_manage(owner_user_id):
    return bool(session.get("is_admin") or (session.get("user_id") and owner_user_id == session.get("user_id")))


@app.get("/api/layers")
def list_layers():
    conn = db_connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT id, nome, tipo, url, nome_camada, nome_arquivo, abrangencia, owner_user_id, created_at FROM commap_layers ORDER BY id DESC")
            rows = cur.fetchall()
            return jsonify({"layers": [layer_to_dict(row, session.get("user_id"), bool(session.get("is_admin"))) for row in rows]})
    finally:
        conn.close()


def validate_layer_metadata(payload):
    nome = str(payload.get("nome", "")).strip()
    tipo = str(payload.get("tipo", "")).upper().strip()
    if tipo in ("XYZ", "OAM", "ORTOFOTO"):
        tipo = "TMS"
    url = str(payload.get("url", "")).strip() or None
    nome_camada = str(payload.get("nome_camada", "")).strip() or None
    allowed = ("GEOJSON", "SHPZIP", "WMS", "WFS", "TMS", "WMTS", "XYZ", "OAM", "ORTOFOTO")
    if not nome or tipo not in allowed:
        raise ValueError("Informe um nome e um tipo WMS, WFS, TMS, WMTS, Shapefile (.zip) ou GeoJSON.")
    if tipo not in ("GEOJSON", "SHPZIP"):
        normalized = (
            (url or "")
            .replace("{z}", "1")
            .replace("{x}", "1")
            .replace("{y}", "1")
            .replace("{-y}", "1")
            .replace("{TileMatrix}", "1")
            .replace("{TileRow}", "1")
            .replace("{TileCol}", "1")
        )
        parsed_url = urlparse(normalized)
        if not url or parsed_url.scheme not in ("http", "https") or not parsed_url.netloc:
            raise ValueError("Informe uma URL HTTP/HTTPS válida.")
    else:
        url = None
    if tipo in ("WMS", "WFS") and not nome_camada:
        raise ValueError("Informe o nome técnico da camada (layers/typeName).")
    if tipo in ("GEOJSON", "SHPZIP"):
        nome_camada = None
    abrangencia = payload.get("abrangencia") or []
    if isinstance(abrangencia, str):
        abrangencia = [x.strip().upper() for x in abrangencia.split(",") if x.strip()]
    if not isinstance(abrangencia, list):
        raise ValueError("A abrangência deve ser uma lista de siglas de estados.")
    abrangencia = [str(x).strip().upper() for x in abrangencia if str(x).strip()]
    return nome, tipo, url, nome_camada, abrangencia


@app.post("/api/layers")
@login_required
def create_layer():
    payload = request.get_json(silent=True) or {}
    try:
        nome, tipo, url, nome_camada, abrangencia = validate_layer_metadata(payload)
        if tipo in ("GEOJSON", "SHPZIP"):
            return jsonify({"error": "Para cadastrar arquivos, utilize o envio GeoJSON ou Shapefile ZIP."}), 400
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO commap_layers (nome, tipo, url, nome_camada, abrangencia, owner_user_id)
                               VALUES (%s, %s, %s, %s, %s, %s) RETURNING id""",
                            (nome, tipo, url, nome_camada, Json(abrangencia), session.get("user_id")))
                layer_id = cur.fetchone()[0]
        return jsonify({"status": "ok", "id": layer_id}), 201
    finally:
        conn.close()


@app.post("/api/layers/geojson")
@login_required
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
    raw_states = request.form.get("abrangencia", "")
    states = [x.strip().upper() for x in raw_states.split(",") if x.strip()]
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO commap_layers (nome, tipo, geojson, nome_arquivo, abrangencia, owner_user_id) VALUES (%s, 'GEOJSON', %s, %s, %s, %s) RETURNING id",
                            (nome, Json(geojson), file.filename, Json(states), session.get("user_id")))
                layer_id = cur.fetchone()[0]
        return jsonify({"status": "ok", "id": layer_id}), 201
    finally:
        conn.close()


@app.post("/api/layers/shapefile")
@login_required
def upload_shapefile_layer():
    import zipfile
    import io
    file = request.files.get("file")
    nome = str(request.form.get("nome", "")).strip()
    if not file or not nome:
        return jsonify({"error": "Selecione um Shapefile ZIP e informe o nome da camada."}), 400
    raw = file.read(25 * 1024 * 1024 + 1)
    if len(raw) > 25 * 1024 * 1024:
        return jsonify({"error": "O arquivo ZIP ultrapassa o limite de 25 MB."}), 413
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            entries = [info for info in archive.infolist() if not info.is_dir()]
            names = [info.filename.replace("\\", "/").lower() for info in entries]
            if len(entries) > 1000 or sum(info.file_size for info in entries) > 100 * 1024 * 1024:
                return jsonify({"error": "O conteúdo descompactado do ZIP excede os limites de segurança."}), 413
            if any(n.startswith("/") or n.startswith("../") or "/../" in n or ":" in n.split("/")[0] for n in names):
                return jsonify({"error": "O ZIP contém caminhos inválidos."}), 400
            shp_stems = {n[:-4] for n in names if n.endswith(".shp")}
            shx_stems = {n[:-4] for n in names if n.endswith(".shx")}
            dbf_stems = {n[:-4] for n in names if n.endswith(".dbf")}
            if not shp_stems or not (shp_stems & shx_stems & dbf_stems):
                return jsonify({"error": "O ZIP precisa conter arquivos .shp, .shx e .dbf correspondentes do mesmo Shapefile."}), 400
    except zipfile.BadZipFile:
        return jsonify({"error": "O arquivo enviado não é um ZIP válido."}), 400
    states = [x.strip().upper() for x in request.form.get("abrangencia", "").split(",") if x.strip()]
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO commap_layers (nome, tipo, arquivo_zip, nome_arquivo, abrangencia, owner_user_id) VALUES (%s, 'SHPZIP', %s, %s, %s, %s) RETURNING id",
                            (nome, psycopg2.Binary(raw), file.filename, Json(states), session.get("user_id")))
                layer_id = cur.fetchone()[0]
        return jsonify({"status": "ok", "id": layer_id}), 201
    finally:
        conn.close()


@app.get("/api/layers/<int:layer_id>/archive")
def download_shapefile_layer(layer_id):
    conn = db_connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT nome_arquivo, arquivo_zip FROM commap_layers WHERE id=%s AND tipo='SHPZIP'", (layer_id,))
            row = cur.fetchone()
            if not row:
                return jsonify({"error": "Shapefile não encontrado."}), 404
            response = make_response(bytes(row["arquivo_zip"]))
            response.headers["Content-Type"] = "application/zip"
            safe_name = re.sub(r"[^A-Za-z0-9_.-]+", "_", row["nome_arquivo"] or f"camada_{layer_id}.zip")
            response.headers["Content-Disposition"] = f'attachment; filename="{safe_name}"'
            return response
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
            cur.execute("SELECT tipo, geojson FROM commap_layers WHERE id=%s AND tipo='GEOJSON'", (layer_id,))
            row = cur.fetchone()
            if not row:
                return jsonify({"error": "GeoJSON não encontrado."}), 404
            return jsonify(row["geojson"])
    finally:
        conn.close()


@app.put("/api/layers/<int:layer_id>")
@login_required
def update_layer(layer_id):
    payload = request.get_json(silent=True) or {}
    conn = db_connect()
    try:
        with conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT owner_user_id, tipo FROM commap_layers WHERE id=%s FOR UPDATE", (layer_id,))
                row = cur.fetchone()
                if not row:
                    return jsonify({"error": "Camada não encontrada."}), 404
                if not can_manage(row["owner_user_id"]):
                    return jsonify({"error": "Você só pode editar dados cadastrados por você."}), 403
                try:
                    nome, tipo, url, nome_camada, abrangencia = validate_layer_metadata(payload)
                except ValueError as exc:
                    return jsonify({"error": str(exc)}), 400
                if row["tipo"] in ("GEOJSON", "SHPZIP") and tipo != row["tipo"]:
                    return jsonify({"error": "O formato de um arquivo cadastrado não pode ser alterado. Envie uma nova versão do mesmo formato."}), 400
                if row["tipo"] not in ("GEOJSON", "SHPZIP") and tipo in ("GEOJSON", "SHPZIP"):
                    return jsonify({"error": "Para mudar o tipo de dado, cadastre um novo arquivo ou serviço."}), 400
                cur.execute("UPDATE commap_layers SET nome=%s, tipo=%s, url=%s, nome_camada=%s, abrangencia=%s, updated_at=NOW() WHERE id=%s",
                            (nome, tipo, url, nome_camada, Json(abrangencia), layer_id))
        return jsonify({"status": "ok"})
    finally:
        conn.close()


@app.delete("/api/layers/<int:layer_id>")
@login_required
def delete_layer(layer_id):
    conn = db_connect()
    try:
        with conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT owner_user_id FROM commap_layers WHERE id=%s FOR UPDATE", (layer_id,))
                row = cur.fetchone()
                if not row:
                    return jsonify({"error": "Camada não encontrada."}), 404
                if not can_manage(row["owner_user_id"]):
                    return jsonify({"error": "Você só pode excluir dados cadastrados por você."}), 403
                cur.execute("DELETE FROM commap_layers WHERE id=%s", (layer_id,))
        return jsonify({"status": "ok"})
    finally:
        conn.close()


@app.put("/api/layers/<int:layer_id>/file")
@login_required
def replace_layer_file(layer_id):
    import io
    import zipfile
    file = request.files.get("file")
    if not file:
        return jsonify({"error": "Selecione o novo arquivo."}), 400
    conn = db_connect()
    try:
        with conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT owner_user_id, tipo FROM commap_layers WHERE id=%s FOR UPDATE", (layer_id,))
                layer = cur.fetchone()
                if not layer:
                    return jsonify({"error": "Dado não encontrado."}), 404
                if not can_manage(layer["owner_user_id"]):
                    return jsonify({"error": "Você só pode atualizar arquivos cadastrados por você."}), 403
                nome = str(request.form.get("nome", "")).strip()
                states = [x.strip().upper() for x in request.form.get("abrangencia", "").split(",") if x.strip()]
                if layer["tipo"] == "GEOJSON":
                    raw = file.read(8 * 1024 * 1024 + 1)
                    if len(raw) > 8 * 1024 * 1024:
                        return jsonify({"error": "O GeoJSON ultrapassa o limite de 8 MB."}), 413
                    try:
                        geojson = json.loads(raw.decode("utf-8-sig"))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        return jsonify({"error": "Arquivo GeoJSON inválido."}), 400
                    if not isinstance(geojson, dict) or geojson.get("type") not in ("FeatureCollection", "Feature", "GeometryCollection", "Point", "MultiPoint", "LineString", "MultiLineString", "Polygon", "MultiPolygon"):
                        return jsonify({"error": "Estrutura GeoJSON não reconhecida."}), 400
                    cur.execute("UPDATE commap_layers SET geojson=%s, nome_arquivo=%s, nome=COALESCE(NULLIF(%s,''),nome), abrangencia=%s, updated_at=NOW() WHERE id=%s",
                                (Json(geojson), file.filename, nome, Json(states), layer_id))
                elif layer["tipo"] == "SHPZIP":
                    raw = file.read(25 * 1024 * 1024 + 1)
                    if len(raw) > 25 * 1024 * 1024:
                        return jsonify({"error": "O arquivo ZIP ultrapassa o limite de 25 MB."}), 413
                    try:
                        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
                            entries = [info for info in archive.infolist() if not info.is_dir()]
                            names = [info.filename.replace("\\", "/").lower() for info in entries]
                            if len(entries) > 1000 or sum(info.file_size for info in entries) > 100 * 1024 * 1024:
                                return jsonify({"error": "O conteúdo descompactado do ZIP excede os limites de segurança."}), 413
                            if any(n.startswith("/") or n.startswith("../") or "/../" in n or ":" in n.split("/")[0] for n in names):
                                return jsonify({"error": "O ZIP contém caminhos inválidos."}), 400
                            shp_stems = {n[:-4] for n in names if n.endswith(".shp")}
                            shx_stems = {n[:-4] for n in names if n.endswith(".shx")}
                            dbf_stems = {n[:-4] for n in names if n.endswith(".dbf")}
                            if not shp_stems or not (shp_stems & shx_stems & dbf_stems):
                                return jsonify({"error": "O ZIP precisa conter .shp, .shx e .dbf correspondentes."}), 400
                    except zipfile.BadZipFile:
                        return jsonify({"error": "O arquivo enviado não é um ZIP válido."}), 400
                    cur.execute("UPDATE commap_layers SET arquivo_zip=%s, nome_arquivo=%s, nome=COALESCE(NULLIF(%s,''),nome), abrangencia=%s, updated_at=NOW() WHERE id=%s",
                                (psycopg2.Binary(raw), file.filename, nome, Json(states), layer_id))
                else:
                    return jsonify({"error": "Este registro não é um arquivo substituível."}), 400
        return jsonify({"status": "ok"})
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
                raise ValueError("O serviço geoespacial deve estar hospedado em um endereço público.")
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
        base_params = {
            key.lower(): value
            for key, value in parse_qsl(parsed.query, keep_blank_values=True)
            if key.lower() not in {"service", "request", "version", "typename", "typenames",
                                   "outputformat", "srsname", "count", "maxfeatures"}
        }
        last_error = "O serviço não retornou GeoJSON."
        # Diferentes servidores implementam versões distintas do padrão WFS.
        attempts = [
            ("2.0.0", "typeNames", "count"),
            ("1.1.0", "typeName", "maxFeatures"),
            ("1.0.0", "typeName", "maxFeatures"),
        ]
        for version, type_key, limit_key in attempts:
            params = dict(base_params)
            params.update({
                "service": "WFS",
                "version": version,
                "request": "GetFeature",
                type_key: row["nome_camada"],
                "outputFormat": "application/json",
                "srsName": "EPSG:4326",
                limit_key: "5000",
            })
            target = urlunparse(parsed._replace(query=urlencode(params)))
            req = Request(target, headers={
                "User-Agent": "GeoPortal-Favelas/2.0",
                "Accept": "application/geo+json, application/json, */*"
            })
            try:
                with urlopen(req, timeout=35) as upstream:
                    raw = upstream.read(20 * 1024 * 1024 + 1)
                if len(raw) > 20 * 1024 * 1024:
                    return jsonify({"error": "A resposta WFS ultrapassou o limite de 20 MB. Reduza a abrangência ou filtre a camada no servidor."}), 413
                data = json.loads(raw.decode("utf-8-sig"))
                if isinstance(data, dict) and data.get("type") in ("FeatureCollection", "Feature"):
                    response = jsonify(data)
                    response.headers["Cache-Control"] = "public, max-age=60"
                    if request.args.get("download") == "1":
                        response.headers["Content-Disposition"] = f'attachment; filename="wfs_camada_{layer_id}.geojson"'
                    return response
                last_error = "O servidor respondeu, mas não retornou GeoJSON."
            except Exception as exc:
                last_error = str(exc)

        raise RuntimeError(last_error)
    except Exception as exc:
        log.warning("Falha ao consultar WFS %s: %s", layer_id, exc)
        return jsonify({"error": "Não foi possível consultar o WFS. Verifique o endereço, o nome técnico da camada, a versão suportada e se o servidor oferece saída GeoJSON. Detalhe: " + str(exc)}), 502


@app.get("/api/layers/<int:layer_id>/wms")
def proxy_wms_tile(layer_id):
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
        # Normaliza parâmetros existentes na URL (incluindo SERVICE=..., VERSION=...).
        params = {
            key.lower(): value
            for key, value in parse_qsl(parsed.query, keep_blank_values=True)
            if key.lower() not in {"service", "request", "layers", "layer", "bbox",
                                   "width", "height", "srs", "crs", "format",
                                   "transparent", "version", "styles"}
        }
        allowed = {
            "version", "styles", "format", "transparent", "width", "height",
            "bbox", "srs", "crs", "exceptions", "time", "elevation",
            "cql_filter", "env", "viewparams", "feature_count", "bgcolor",
            "format_options", "buffer", "tiled", "sld", "sld_body"
        }
        for key, value in request.args.items():
            lower = key.lower()
            if lower in allowed:
                params[lower] = value

        # Leaflet envia BBOX/WIDTH/HEIGHT/SRS por tile. WMS 1.1.1 evita
        # ambiguidades de ordem dos eixos comuns em servidores WMS 1.3.0.
        params.update({
            "service": "WMS",
            "request": "GetMap",
            "version": "1.1.1",
            "layers": row["nome_camada"],
            "styles": params.get("styles", ""),
            "format": params.get("format", "image/png"),
            "transparent": params.get("transparent", "true"),
            "width": params.get("width", "256"),
            "height": params.get("height", "256"),
        })
        if "bbox" not in params:
            return jsonify({"error": "Requisição WMS sem BBOX. Atualize a página e tente novamente."}), 400
        if "srs" not in params and "crs" not in params:
            params["srs"] = "EPSG:3857"

        target = urlunparse(parsed._replace(query=urlencode(params)))
        req = Request(target, headers={
            "User-Agent": "GeoPortal-Favelas/2.0",
            "Accept": "image/png,image/jpeg,image/webp,*/*"
        })
        with urlopen(req, timeout=35) as upstream:
            content_type = upstream.headers.get("Content-Type", "image/png").split(";")[0].strip()
            payload = upstream.read(8 * 1024 * 1024 + 1)
            if len(payload) > 8 * 1024 * 1024:
                return jsonify({"error": "Resposta WMS excedeu 8 MB."}), 502
        if not content_type.lower().startswith("image/"):
            preview = payload[:1200].decode("utf-8", errors="replace")
            log.warning("WMS %s retornou conteúdo não-imagem: %s", layer_id, preview)
            return jsonify({"error": "O servidor WMS não retornou uma imagem. Confira o GetCapabilities, o nome técnico da camada e a disponibilidade do serviço."}), 502

        response = make_response(payload)
        response.headers["Content-Type"] = content_type
        response.headers["Cache-Control"] = "public, max-age=300"
        return response
    except Exception as exc:
        log.warning("Falha no proxy WMS %s: %s", layer_id, exc)
        return jsonify({"error": "Não foi possível obter imagem do WMS. Verifique URL, nome da camada e compatibilidade do serviço. Detalhe: " + str(exc)}), 502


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
                if cur.fetchone()[0] == 0:
                    for base in bases:
                        if isinstance(base, dict) and base.get("nomeBase") and base.get("instituicao"):
                            insert_base(cur, base)
        return jsonify({"status": "ok", "message": "Carga inicial verificada."})
    finally:
        conn.close()


@app.post("/api/bases/user")
@login_required
def create_user_base():
    base = request.get_json(silent=True) or {}
    if not base.get("instituicao") or not base.get("nomeBase") or not isinstance(base.get("camadas"), list):
        return jsonify({"error": "Dados incompletos para cadastrar a base."}), 400
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                new_id = insert_base(cur, base, session.get("user_id"))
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
@login_required
def update_base(base_id):
    base = request.get_json(silent=True) or {}
    if not base.get("instituicao") or not base.get("nomeBase") or not isinstance(base.get("camadas"), list):
        return jsonify({"error": "Dados incompletos para atualização."}), 400
    conn = db_connect()
    try:
        with conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT owner_user_id FROM commap_bases WHERE id=%s FOR UPDATE", (base_id,))
                owner = cur.fetchone()
                if not owner:
                    return jsonify({"error": "Base não encontrada."}), 404
                if not can_manage(owner["owner_user_id"]):
                    return jsonify({"error": "Você só pode editar dados cadastrados por você."}), 403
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
@login_required
def delete_base(base_id):
    conn = db_connect()
    try:
        with conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT owner_user_id FROM commap_bases WHERE id=%s FOR UPDATE", (base_id,))
                owner = cur.fetchone()
                if not owner:
                    return jsonify({"error": "Base não encontrada."}), 404
                if not can_manage(owner["owner_user_id"]):
                    return jsonify({"error": "Você só pode excluir dados cadastrados por você."}), 403
                cur.execute("DELETE FROM commap_bases WHERE id=%s", (base_id,))
        return jsonify({"status": "ok"})
    finally:
        conn.close()


@app.post("/api/auth/register")
def register_user():
    payload = request.get_json(silent=True) or {}
    nome = str(payload.get("nome", "")).strip()
    cpf = re.sub(r"\D", "", str(payload.get("cpf", "")))
    email = str(payload.get("email", "")).strip().lower()
    endereco = str(payload.get("endereco", "")).strip()
    password = str(payload.get("password", ""))
    if not all((nome, cpf, email, endereco, password)):
        return jsonify({"error": "Preencha nome, CPF, e-mail, endereço e senha."}), 400
    if len(cpf) != 11 or len(set(cpf)) == 1:
        return jsonify({"error": "Informe um CPF válido com 11 números."}), 400
    if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email):
        return jsonify({"error": "Informe um endereço de e-mail válido."}), 400
    if len(password) < 8:
        return jsonify({"error": "A senha deve ter pelo menos 8 caracteres."}), 400
    conn = db_connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO commap_users (nome, cpf, email, endereco, password_hash) VALUES (%s,%s,%s,%s,%s) RETURNING id",
                            (nome, cpf, email, endereco, generate_password_hash(password)))
                user_id = cur.fetchone()[0]
        session.clear()
        session["user_id"] = user_id
        session.permanent = True
        return jsonify({"status": "ok", "user": {"id": user_id, "nome": nome, "email": email}, "role": "user"}), 201
    except psycopg2.errors.UniqueViolation:
        return jsonify({"error": "Já existe uma conta cadastrada com este CPF ou e-mail."}), 409
    finally:
        conn.close()


@app.post("/api/auth/login")
def user_login():
    payload = request.get_json(silent=True) or {}
    login = str(payload.get("login", "")).strip()
    password = str(payload.get("password", ""))
    conn = db_connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT id, nome, email, password_hash FROM commap_users WHERE lower(email)=lower(%s) OR cpf=%s LIMIT 1",
                        (login, re.sub(r"\D", "", login)))
            user = cur.fetchone()
        if not user or not check_password_hash(user["password_hash"], password):
            return jsonify({"error": "E-mail/CPF ou senha incorretos."}), 401
        session.clear()
        session["user_id"] = user["id"]
        session.permanent = True
        return jsonify({"status": "ok", "role": "user", "user": {"id": user["id"], "nome": user["nome"], "email": user["email"]}})
    finally:
        conn.close()


@app.get("/api/auth/me")
def auth_me():
    if session.get("is_admin"):
        return jsonify({"authenticated": True, "role": "admin", "user": {"nome": "Administrador"}})
    user = current_user()
    if not user:
        return jsonify({"authenticated": False, "role": None, "user": None})
    user.pop("cpf", None)
    user.pop("endereco", None)
    return jsonify({"authenticated": True, "role": "user", "user": user})


@app.post("/api/auth/logout")
def auth_logout():
    session.clear()
    return jsonify({"status": "ok"})


@app.get("/api/dashboard")
@login_required
def dashboard_data():
    user_id = session.get("user_id")
    is_admin = bool(session.get("is_admin"))
    conn = db_connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if is_admin:
                cur.execute("SELECT (SELECT COUNT(*) FROM commap_bases) + (SELECT COUNT(*) FROM commap_layers) AS total_dados, (SELECT COUNT(*) FROM commap_bases WHERE owner_user_id IS NOT NULL) + (SELECT COUNT(*) FROM commap_layers WHERE owner_user_id IS NOT NULL) AS dados_compartilhados")
            else:
                cur.execute("SELECT (SELECT COUNT(*) FROM commap_bases WHERE owner_user_id=%s) + (SELECT COUNT(*) FROM commap_layers WHERE owner_user_id=%s) AS dados_compartilhados, (SELECT COUNT(*) FROM commap_bases) + (SELECT COUNT(*) FROM commap_layers) AS total_dados", (user_id, user_id))
            totals = dict(cur.fetchone())
            cur.execute("""
                SELECT estado, COUNT(*) AS total FROM (
                    SELECT jsonb_array_elements_text(COALESCE(abrangencia, '[]'::jsonb)) AS estado FROM commap_bases
                    UNION ALL
                    SELECT jsonb_array_elements_text(COALESCE(abrangencia, '[]'::jsonb)) AS estado FROM commap_layers
                ) d WHERE estado <> '' GROUP BY estado ORDER BY estado
            """)
            by_state = [{"estado": r["estado"], "total": r["total"]} for r in cur.fetchall()]
            if user_id:
                cur.execute("SELECT COUNT(*) AS total FROM commap_bases WHERE owner_user_id=%s", (user_id,))
            else:
                cur.execute("SELECT 0 AS total")
            own_bases = int(cur.fetchone()["total"] or 0)

            if user_id:
                cur.execute("SELECT COUNT(*) AS total FROM commap_layers WHERE owner_user_id=%s", (user_id,))
            else:
                cur.execute("SELECT 0 AS total")
            own_layers = int(cur.fetchone()["total"] or 0)
            return jsonify({"total_dados": totals["total_dados"], "dados_compartilhados": totals["dados_compartilhados"], "meus_dados": own_bases + own_layers, "total_bases": own_bases, "total_camadas": own_layers, "por_estado": by_state, "role": "admin" if is_admin else "user"})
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
