"""Flask app: road acceptance key-governance pages."""

import csv
import io
import os

from flask import (Flask, flash, redirect, render_template, request,
                   send_from_directory, url_for)

from . import db, keys

MAX_UPLOAD_BYTES = 5 * 1024 * 1024


def create_app(test_config=None):
    app = Flask(__name__, template_folder="../templates", static_folder="../static")
    app.config.from_mapping(
        SECRET_KEY=os.environ.get("SECRET_KEY", "dev-only-road-key"),
        DATABASE=os.environ.get("DATABASE", "/data/roadkey.sqlite3"),
        MAX_CONTENT_LENGTH=MAX_UPLOAD_BYTES,
        SEED_DEMO=os.environ.get("SEED_DEMO", "1") == "1",
    )
    if test_config:
        app.config.update(test_config)
    app.teardown_appcontext(db.close_db)

    with app.app_context():
        db.init_db(seed=app.config.get("SEED_DEMO", True))

    def station_or_404(station_id):
        station = db.get_station(station_id)
        if station is None:
            return None
        return station

    @app.get("/")
    def index():
        return render_template("index.html", stations=db.list_stations())

    @app.get("/guide")
    def guide():
        stations = db.list_stations()
        demo = next((s for s in stations if s["name"].startswith("示例站")), None)
        if demo is None:
            demo = stations[0] if stations else None
        return render_template("guide.html", demo=demo)

    @app.post("/stations")
    def create_station():
        name = request.form.get("name", "")
        raw_headers = request.form.get("headers", "")
        headers = [h.strip() for h in raw_headers.replace("，", ",").split(",")]
        try:
            station_id = db.create_station(name, headers)
        except ValueError as exc:
            flash(str(exc), "error")
            return redirect(url_for("index"))
        flash("站点已创建，请导入首批数据。", "ok")
        return redirect(url_for("station", station_id=station_id))

    @app.get("/station/<int:station_id>")
    def station(station_id):
        station = station_or_404(station_id)
        if station is None:
            return "站点不存在", 404
        batches = db.list_batches(station_id)
        return render_template(
            "station.html",
            station=station,
            active=db.active_keyset(station_id),
            proposed=db.proposed_keyset(station_id),
            batches=batches,
            batch_status={b["id"]: b["status"] for b in batches},
            keysets=db.list_keysets(station_id),
            events=db.list_events(station_id, limit=12),
        )

    @app.post("/station/<int:station_id>/import")
    def import_batch(station_id):
        station = station_or_404(station_id)
        if station is None:
            return "站点不存在", 404
        upload = request.files.get("file")
        batch_id = request.form.get("batch_id", "")
        if upload is None or not upload.filename:
            flash("请选择 CSV 文件。", "error")
            return redirect(url_for("station", station_id=station_id))
        try:
            text = upload.read().decode("utf-8-sig")
            reader = csv.reader(io.StringIO(text))
            rows = list(reader)
        except (UnicodeDecodeError, csv.Error) as exc:
            flash("CSV 读取失败：%s" % exc, "error")
            return redirect(url_for("station", station_id=station_id))
        if not rows:
            flash("CSV 为空。", "error")
            return redirect(url_for("station", station_id=station_id))
        headers = [h.strip() for h in rows[0]]
        if headers != station["headers"]:
            flash("表头与站点不一致。站点表头：%s" % "、".join(station["headers"]),
                  "error")
            return redirect(url_for("station", station_id=station_id))
        cells = [r for r in rows[1:] if any(c.strip() for c in r)]
        try:
            result = db.import_batch(station_id, upload.filename, batch_id, cells)
        except ValueError as exc:
            flash(str(exc), "error")
            return redirect(url_for("station", station_id=station_id))
        if result["status"] == "released":
            flash("批 %s 已入仓（%d 行）。" % (result["batch_id"], result["rows"]), "ok")
        else:
            flash("批 %s 整批待核（%d 行）：%s" % (
                result["batch_id"], result["rows"], "；".join(result["reasons"])),
                "error")
        return redirect(url_for("station", station_id=station_id))

    @app.get("/station/<int:station_id>/keys")
    def key_lab(station_id):
        station = station_or_404(station_id)
        if station is None:
            return "站点不存在", 404
        search = db.search_minimal_keys(station_id)
        preview = None
        preview_columns = [c for c in request.args.getlist("preview") if c]
        if preview_columns:
            try:
                preview_columns = keys.candidate_columns(station["headers"], preview_columns)
                if len(preview_columns) > db.MAX_KEY_COLUMNS:
                    raise ValueError("最多勾选 %d 列" % db.MAX_KEY_COLUMNS)
                problems = db.key_problems(station_id, preview_columns)
                preview = {
                    "columns": preview_columns,
                    "problems": problems,
                    "ok": not problems,
                }
            except ValueError as exc:
                flash(str(exc), "error")
        return render_template(
            "keys.html",
            station=station,
            search=search,
            active=db.active_keyset(station_id),
            proposed=db.proposed_keyset(station_id),
            preview=preview,
            keysets=db.list_keysets(station_id),
        )

    @app.post("/station/<int:station_id>/keys/propose")
    def propose_key(station_id):
        station = station_or_404(station_id)
        if station is None:
            return "站点不存在", 404
        columns = request.form.getlist("column")
        try:
            db.propose_key(station_id, columns, request.form.get("note", ""))
        except ValueError as exc:
            flash(str(exc), "error")
            return redirect(url_for("key_lab", station_id=station_id))
        flash("候选键已登记，尚未切换；当前查询和收批仍用原键。", "ok")
        return redirect(url_for("key_lab", station_id=station_id))

    @app.post("/station/<int:station_id>/keys/activate")
    def activate_key(station_id):
        station = station_or_404(station_id)
        if station is None:
            return "站点不存在", 404
        try:
            result = db.activate_proposal(station_id)
        except ValueError as exc:
            flash(str(exc), "error")
            return redirect(url_for("key_lab", station_id=station_id))
        if result["ok"]:
            flash("已切换生效键为 %s，放行 %d 个待核批。" % (
                "、".join(result["columns"]), result["pending_released"]), "ok")
        else:
            flash("候选键验数未通过，沿用原键与供数范围。反例如下。", "error")
        return redirect(url_for("key_lab", station_id=station_id))

    @app.post("/station/<int:station_id>/keys/cancel")
    def cancel_key(station_id):
        station = station_or_404(station_id)
        if station is None:
            return "站点不存在", 404
        try:
            db.cancel_proposal(station_id)
        except ValueError as exc:
            flash(str(exc), "error")
        else:
            flash("候选键已撤销，原键不变。", "ok")
        return redirect(url_for("key_lab", station_id=station_id))

    @app.post("/station/<int:station_id>/revalidate")
    def revalidate(station_id):
        station = station_or_404(station_id)
        if station is None:
            return "站点不存在", 404
        include_pending = request.form.get("include_pending") == "1"
        try:
            result = db.revalidate(station_id, include_pending=include_pending)
        except ValueError as exc:
            flash(str(exc), "error")
            return redirect(url_for("key_lab", station_id=station_id))
        if result["ok"]:
            flash("复验通过（%s）。" % result["scope"], "ok")
        else:
            flash("复验未通过（%s），沿用原键和供数范围。" % result["scope"], "error")
        return redirect(url_for("key_lab", station_id=station_id))

    @app.route("/station/<int:station_id>/query", methods=["GET", "POST"])
    def query(station_id):
        station = station_or_404(station_id)
        if station is None:
            return "站点不存在", 404
        keysets = db.list_keysets(station_id)
        selected_id = request.values.get("keyset_id", type=int)
        if selected_id is None:
            active = db.active_keyset(station_id)
            selected_id = active["id"] if active else None
        selected = db.get_keyset(selected_id) if selected_id else None
        values = {}
        include_pending = request.values.get("include_pending") == "1"
        matches = None
        error = None
        if selected is not None:
            for column in selected["columns"]:
                values[column] = request.form.get(
                    "k_" + column, request.args.get("k_" + column, ""))
            if request.method == "POST":
                try:
                    matches, _ = db.find_rows_by_key(
                        station_id, selected["id"], values,
                        include_pending=include_pending,
                    )
                except ValueError as exc:
                    error = str(exc)
        return render_template(
            "query.html", station=station, keysets=keysets,
            selected=selected, values=values, matches=matches,
            error=error, include_pending=include_pending,
        )

    @app.get("/station/<int:station_id>/rows")
    def rows(station_id):
        station = station_or_404(station_id)
        if station is None:
            return "站点不存在", 404
        active = db.active_keyset(station_id)
        columns = active["columns"] if active else []
        problems = db.key_problems(station_id, columns) if columns else []
        records = db.collect_rows(station_id)
        return render_template(
            "rows.html", station=station, active=active,
            problems=problems, records=records,
        )

    @app.post("/station/<int:station_id>/row/<int:row_id>/edit")
    def edit_row(station_id, row_id):
        station = station_or_404(station_id)
        if station is None:
            return "站点不存在", 404
        column = request.form.get("column", "")
        value = request.form.get("value", "")
        try:
            db.edit_row(station_id, row_id, column, value)
        except ValueError as exc:
            flash(str(exc), "error")
        else:
            flash("已修改行 %s 的 %s；生效键与供数范围未动，请按需复验。" % (
                row_id, column), "ok")
        return redirect(url_for("rows", station_id=station_id))

    @app.get("/samples/<name>")
    def sample(name):
        folder = os.path.join(os.path.dirname(app.root_path), "samples")
        return send_from_directory(folder, name, as_attachment=True)

    return app
