"""
フェーズ2: レビューの定点観測（全名簿ハイブリッド・ローリング）

対象 = 監視リスト ∪「活動中(直近 ACTIVE_DAYS 日に同接>=1)」と「それ以外の全名簿」を、
どちらも last_review_check_at の古い順（未取得が先頭）に並べ、REVIEW_REST_PCT % を後者に
割り当てて混ぜる（案D本丸＝低CCU高販売を取りこぼさない）。
1ゲーム=1コールで store の appreviews を叩き、query_summary の総数だけを
review_snapshots に保存する（レビュー本文は取得しない）。

メモ:
- 取得口は store.steampowered.com（ストアフロント）。CCU巡回が使う Web API
  キー(STEAM_API_KEY)は不要・送らない＝CCUの10万/日コール枠とは別系統。
- レート上限は Valve 非公表・IP単位。GitHub Actions は共有IPなので控えめに。
  安全策: スロットル + 429バックオフ + cap で1回の件数を上限化（daily_sweep と同じ作り）。
- 失敗したゲームは last_review_check_at を進めない＝次回再試行（daily_sweep と同様）。
  全名簿ローリングなので、失敗分は次回また「古い順」で拾い直される（取りこぼさない）。
- SAVE_EVERY 件ごとに保存し、MAX_MINUTES で自分から終わる（2026-12-27）。以前は全件を取り終えてから
  まとめて保存していたため、2026-09-25 以降は実行枠(180分)で打ち切られ、1件も残らなくなっていた。
  途中で終わっても、保存した分だけ last_review_check_at が進む＝続きは次の起動が拾う。
- 遅さの原因を後から追えるよう、応答時間・429の回数と待ち時間・毎秒の件数を保存のたびにログへ出す。
"""
import os
import sys
import json
import time
import queue
import threading
import urllib.parse
import urllib.request
import urllib.error
from collections import Counter

import psycopg2
from psycopg2.extras import execute_values

DATABASE_URL = os.environ["DATABASE_URL"]

REVIEW_CAP    = int(os.environ.get("REVIEW_CAP")        or "30000")  # 1回の観測上限
ACTIVE_DAYS   = int(os.environ.get("ACTIVE_DAYS")       or "30")     # 「活動中」の直近日数（仮置き・データで較正）
RATE_PER_SEC  = int(os.environ.get("REVIEW_RATE")       or "8")      # store は控えめに（IP単位・非公表）
WORKERS       = int(os.environ.get("REVIEW_WORKERS")    or "8")
REST_PCT      = int(os.environ.get("REVIEW_REST_PCT")   or "20")     # 活動中でない作品に割り当てる割合（暫定。活動中だけで上限を超えても全名簿が回るように）
SAVE_EVERY    = int(os.environ.get("REVIEW_SAVE_EVERY") or "1000")   # この件数ごとに保存
MAX_MINUTES   = float(os.environ.get("REVIEW_MAX_MINUTES") or "165")  # 自分から終わる時間。ワークフローの timeout-minutes(180) より短く
GRACE_SEC     = 120                                                  # 終了時刻の後、通信中の分を待つ上限
SAMPLE_LOG    = int(os.environ.get("REVIEW_SAMPLE_LOG") or "3")      # 先頭N件の生サマリをログ（検証用）

# ── 1日の上限（クォータ）の設定 ─────────────────────────────────────
# GitHubの無料スケジュールは遅延・取りこぼしが多い。対策としてこのジョブは1日に複数回起動を試み、
# 「直近 MIN_INTERVAL_HOURS 時間に観測した件数」が REVIEW_CAP に届いていれば即終了、
# 届いていなければ残りの枠だけ続きを取る（途中で終わった回の続きが、次の起動に回る）。
JOB_NAME = "review_sweep"
MIN_INTERVAL_HOURS = int(os.environ.get("MIN_INTERVAL_HOURS") or "20")  # 暫定値（環境変数で調整可）
MIN_REMAIN_FRAC = 0.1  # 残り枠が上限のこの割合に満たなければ「今日の分は済み」とみなす
FORCE = (os.environ.get("FORCE") or "").strip().lower() in ("1", "true", "yes")  # 手動で強制実行

REVIEWS_URL = "https://store.steampowered.com/appreviews/"
# 「全体・全言語・全購入種別」の総数を取るためのパラメータ。
# filter / day_range は付けない（時間窓で総数が絞られるのを避ける）。
# ※この組み合わせが本当に "全期間の総数" を返すかは、cap小のテストの実レスポンスで確認する。
REVIEW_PARAMS = {
    "json": "1",
    "language": "all",
    "purchase_type": "all",
    "review_type": "all",
    "num_per_page": "1",   # 本文は要らないので最小化
}

_lock = threading.Lock()
_next = [0.0]
_interval = 1.0 / RATE_PER_SEC

_status = Counter()
_latency = []            # 直近の保存以降の応答時間（秒）
_wait_429 = [0.0]        # 429 で待った時間の合計（秒・全ワーカー合算）
_retry_after = Counter() # 429 の Retry-After ヘッダーの値
_status_lock = threading.Lock()

_deadline = [float("inf")]   # main() が設定する終了時刻（time.monotonic）


def _remaining():
    return _deadline[0] - time.monotonic()


def _throttle():
    with _lock:
        now = time.monotonic()
        if _next[0] > now:
            time.sleep(_next[0] - now)
            now = time.monotonic()
        _next[0] = now + _interval


def _note(code):
    with _status_lock:
        _status[code] += 1


def _timed_open(req):
    """1回の通信。成功・失敗を問わず応答時間を記録する。"""
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.load(r)
    finally:
        with _status_lock:
            _latency.append(time.monotonic() - t0)


def fetch_summary(appid):
    _throttle()
    url = REVIEWS_URL + str(appid) + "?" + urllib.parse.urlencode(REVIEW_PARAMS)
    req = urllib.request.Request(url, headers={"User-Agent": "game-site-review-sweep/0.1"})
    for _ in range(4):
        if _remaining() <= 0:
            _note("time_up")
            return appid, None
        try:
            data = _timed_open(req)
            if data.get("success") != 1:
                _note("not_success")
                return appid, None
            s = data.get("query_summary") or {}
            tp, tn, tr = s.get("total_positive"), s.get("total_negative"), s.get("total_reviews")
            rs = s.get("review_score")
            if not all(isinstance(x, int) for x in (tp, tn, tr)):
                _note("no_summary")
                return appid, None
            _note("ok")
            return appid, (tp, tn, tr, rs if isinstance(rs, int) else None)
        except urllib.error.HTTPError as e:
            if e.code == 429:
                _note("429")
                ra = e.headers.get("Retry-After")
                wait = min(int(ra) if (ra or "").isdigit() else 60, 120)
                wait = max(0.0, min(wait, _remaining()))
                with _status_lock:
                    _retry_after[ra or "なし"] += 1
                    _wait_429[0] += wait
                time.sleep(wait)
                continue
            _note("http_%d" % e.code)
            return appid, None
        except Exception:
            _note("error")
            time.sleep(2)
    _note("giveup")
    return appid, None


def mix_targets(active, rest, limit, rest_pct):
    """活動中(active)とそれ以外(rest)を rest_pct % の割合で混ぜる。片方が尽きたらもう片方で埋める。
    途中で終わっても両方が同じ割合で進むよう、後ろにまとめず均等に散らす。"""
    out, i, j = [], 0, 0
    while len(out) < limit and (i < len(active) or j < len(rest)):
        want_rest = (len(out) + 1) * rest_pct // 100 > j
        if j < len(rest) and (want_rest or i >= len(active)):
            out.append(rest[j]); j += 1
        else:
            if i >= len(active):
                break
            out.append(active[i]); i += 1
    return out


def get_targets(limit):
    """対象 = 全名簿のローリング。「監視リスト ∪ 直近 ACTIVE_DAYS 日に同接>=1」と「それ以外」を、
    それぞれ last_review_check_at の古い順（未取得が先頭）に取り、REST_PCT % で混ぜて limit 件返す。
    直近 MIN_INTERVAL_HOURS 時間に観測済みの作品は除く（FORCE のときは除かない）。"""
    skip_hours = 0 if FORCE else MIN_INTERVAL_HOURS
    is_active = ("(status = 'watchlist' OR (last_active_at IS NOT NULL "
                 " AND last_active_at >= now() - (%s * interval '1 day')))")
    conn = psycopg2.connect(DATABASE_URL)
    try:
        with conn, conn.cursor() as cur:
            groups = []
            for cond in (is_active, "NOT " + is_active):
                cur.execute(
                    "SELECT appid FROM games WHERE " + cond +
                    " AND (last_review_check_at IS NULL "
                    "      OR last_review_check_at <= now() - (%s * interval '1 hour')) "
                    "ORDER BY last_review_check_at ASC NULLS FIRST LIMIT %s",
                    (ACTIVE_DAYS, skip_hours, limit),
                )
                groups.append([r[0] for r in cur.fetchall()])
    finally:
        conn.close()
    return mix_targets(groups[0], groups[1], limit, REST_PCT)


def write_results(rows):
    if not rows:
        return
    appids = [a for (a, _tp, _tn, _tr, _rs) in rows]
    conn = psycopg2.connect(DATABASE_URL)
    try:
        with conn, conn.cursor() as cur:
            execute_values(
                cur,
                "INSERT INTO review_snapshots "
                "(appid, total_positive, total_negative, total_reviews, review_score) VALUES %s",
                rows, page_size=2000,
            )
            execute_values(
                cur,
                "UPDATE games AS g SET last_review_check_at = now() "
                "FROM (VALUES %s) AS v(appid) WHERE g.appid = v.appid",
                [(a,) for a in appids], template="(%s)", page_size=5000,
            )
    finally:
        conn.close()


def remaining_quota():
    """今回観測してよい件数を返す（0 なら今日の分は済み）。FORCE 指定時は常に REVIEW_CAP。
    状態を確認できないときは安全側で REVIEW_CAP（収集を取りこぼさない＝fail-open）。"""
    if FORCE:
        print("[guard] FORCE 指定のため、直近の観測件数を無視して実行します。")
        return REVIEW_CAP
    try:
        conn = psycopg2.connect(DATABASE_URL)
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT count(*) FROM games "
                    "WHERE last_review_check_at > now() - (%s * interval '1 hour')",
                    (MIN_INTERVAL_HOURS,),
                )
                done = cur.fetchone()[0]
        finally:
            conn.close()
    except Exception as e:
        print(f"[guard] 状態の確認に失敗（{e}）。安全側で実行します（fail-open）。")
        return REVIEW_CAP
    left = REVIEW_CAP - done
    if left <= 0 or left < REVIEW_CAP * MIN_REMAIN_FRAC:
        print(f"[guard] 直近 {MIN_INTERVAL_HOURS}h に {done} 件を観測済み（上限 {REVIEW_CAP}）。今回はスキップします。")
        return 0
    print(f"[guard] 直近 {MIN_INTERVAL_HOURS}h の観測は {done} 件。残り枠 {left} 件を取ります。")
    return left


def mark_success():
    """1件以上保存できた回を job_state に記録する（点検用。スキップの判断には使わない）。"""
    try:
        conn = psycopg2.connect(DATABASE_URL)
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO job_state (job, last_success_at) VALUES (%s, now()) "
                    "ON CONFLICT (job) DO UPDATE SET last_success_at = EXCLUDED.last_success_at",
                    (JOB_NAME,),
                )
        finally:
            conn.close()
        print(f"[guard] 成功を記録しました（job={JOB_NAME}）。")
    except Exception as e:
        print(f"[guard] 成功の記録に失敗（{e}）。")


def log_progress(done, total, saved, t0):
    """保存のたびに、その区間の応答時間と、ここまでの累計を1行で出す（遅さの原因を後から追うため）。"""
    with _status_lock:
        lat = sorted(_latency)
        _latency.clear()
        status, waited, ra = dict(_status), _wait_429[0], dict(_retry_after)
    el = max(time.monotonic() - t0, 0.001)
    if lat:
        lat_s = (f"応答 中央値={lat[len(lat) // 2]:.2f}s 95%={lat[int(len(lat) * 0.95)]:.2f}s "
                 f"最大={lat[-1]:.2f}s")
    else:
        lat_s = "応答 なし"
    print(f"[進捗] {done}/{total} 件 保存={saved} 経過={el / 60:.1f}分 平均={done / el:.2f}件/s | {lat_s} | "
          f"429待ち合計={waited:.0f}s Retry-After={ra} | 内訳={status}")


def run_sweep(targets, t0):
    """targets を並列で観測し、SAVE_EVERY 件ごとに保存する。終了時刻が来たら新しい観測を始めずに終わる。
    戻り値 = (観測した件数, 保存した件数, 時間切れか)。"""
    it, it_lock, out = iter(targets), threading.Lock(), queue.Queue()

    def worker():
        try:
            while _remaining() > 0:
                with it_lock:
                    a = next(it, None)
                if a is None:
                    return
                out.put(fetch_summary(a))
        finally:
            out.put(None)   # このワーカーは終了

    # daemon＝応答が返らない通信が残っていても、保存を終えたらプロセスを終われる
    for _ in range(WORKERS):
        threading.Thread(target=worker, daemon=True).start()

    alive, done, saved, buf, shown = WORKERS, 0, 0, [], 0
    next_save = SAVE_EVERY
    while alive:
        try:
            item = out.get(timeout=max(0.1, _remaining() + GRACE_SEC))
        except queue.Empty:
            print(f"[時間] 通信中の {alive} 件が返らないため、待たずに終わります。")
            break
        if item is None:
            alive -= 1
            continue
        appid, summ = item
        done += 1
        if summ is not None:
            tp, tn, tr, rs = summ
            buf.append((appid, tp, tn, tr, rs))
            if shown < SAMPLE_LOG:
                print(f"  sample appid={appid}: total_reviews={tr} (pos={tp}, neg={tn}, score={rs})")
                shown += 1
        if done >= next_save:
            next_save += SAVE_EVERY
            try:
                write_results(buf)
                saved += len(buf)
                buf = []
            except psycopg2.Error as e:
                # 一時的な接続断で残りを失わない。持ち越して次の区切りで一緒に保存する。
                print(f"[保存] 失敗（{e}）。{len(buf)} 件を次の区切りへ持ち越します。")
            log_progress(done, len(targets), saved, t0)
    write_results(buf)      # 最後の保存に失敗したら、隠さず失敗で終わる
    saved += len(buf)
    log_progress(done, len(targets), saved, t0)
    return done, saved, done < len(targets)


def main():
    t0 = time.monotonic()
    _deadline[0] = t0 + MAX_MINUTES * 60
    limit = remaining_quota()
    if not limit:
        return
    targets = get_targets(limit)
    print(f"今回レビューを観測する対象: {len(targets)} 件 "
          f"(cap={REVIEW_CAP}, active_days={ACTIVE_DAYS}, rest_pct={REST_PCT}, rate={RATE_PER_SEC}/s, "
          f"workers={WORKERS}, 最長 {MAX_MINUTES:g} 分)")
    if not targets:
        return

    if SAMPLE_LOG > 0:
        _, ref = fetch_summary(730)  # CS2 を既知の参照に（パラメータ検証用）
        if ref:
            tp, tn, tr, rs = ref
            print(f"[参照] CS2(730): total_reviews={tr} (pos={tp}, neg={tn}, score={rs}) "
                  f"← Steamストアの『全てのレビュー』件数と概ね一致するか目視確認")
        else:
            print("[参照] CS2(730) の取得に失敗 → パラメータ要再確認")

    done, saved, cut = run_sweep(targets, t0)
    if cut:
        print(f"[時間] {MAX_MINUTES:g} 分で区切りました。残り {len(targets) - done} 件は次の起動が続きから取ります。")
    print(f"取得成功・保存: {saved} 件 / 失敗: {done - saved} 件")
    if not saved:
        # 1件も取れない日を「成功」と記録しない（止まっていることに気づけるように失敗で終える）。
        sys.exit("1件も保存できませんでした。上の内訳（429・応答時間）を確認してください。")
    mark_success()


if __name__ == "__main__":
    main()
