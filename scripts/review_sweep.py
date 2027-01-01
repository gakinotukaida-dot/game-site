"""
フェーズ2: レビューの定点観測（全名簿ハイブリッド・ローリング）

対象 = 監視リスト ∪「活動中(直近 ACTIVE_DAYS 日に同接>=1)」と「それ以外の全名簿」を、
どちらも last_review_check_at の古い順（未取得が先頭）に並べ、REVIEW_REST_PCT % を後者に
割り当てて混ぜる（案D本丸＝低CCU高販売を取りこぼさない）。
1ゲーム=1コールで Steam Web API の GetAppReviews を叩き、query_summary の総数だけを
review_snapshots に保存する（レビュー本文は保存もログ出力もしない）。

メモ:
- 取得口は api.steampowered.com の IUserReviewsService/GetAppReviews（2026-12-28 切替）。
  以前の store.steampowered.com/appreviews は 2026-10-22 に廃止され、JSON を返さなくなった。
  公式: https://partner.steamgames.com/doc/webapi/IUserReviewsService
- キーは不要・送らない（上限が上がるのは作品の発売元のキーだけ。CCU巡回のキー枠を使わないため）。
- キー無しの上限は非公表で、超えると 429。429 が出たら全ワーカーが一緒に待ち、速さを半分に落とす。
- 取得口がまた変わったときに気づけるよう、想定外の返事は中身の先頭をログに残し（BODY_LOG 件まで）、
  全滅なら FAIL_FAST 件で打ち切って「失敗」で終わる。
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
RATE_PER_SEC  = float(os.environ.get("REVIEW_RATE")     or "4")      # 毎秒の件数（暫定。上限は非公表なので控えめに始める）
MIN_RATE      = 1.0                                                  # 429 で落とすときの下限（毎秒）
RATE_UP_AFTER = 1000                                                 # 429 なしでこの件数続いたら、速さを元へ戻していく
WORKERS       = int(os.environ.get("REVIEW_WORKERS")    or "8")
REST_PCT      = int(os.environ.get("REVIEW_REST_PCT")   or "20")     # 活動中でない作品に割り当てる割合（暫定。活動中だけで上限を超えても全名簿が回るように）
SAVE_EVERY    = int(os.environ.get("REVIEW_SAVE_EVERY") or "1000")   # この件数ごとに保存
MAX_MINUTES   = float(os.environ.get("REVIEW_MAX_MINUTES") or "165")  # 自分から終わる時間。ワークフローの timeout-minutes(180) より短く
GRACE_SEC     = 120                                                  # 終了時刻の後、通信中の分を待つ上限
SAMPLE_LOG    = int(os.environ.get("REVIEW_SAMPLE_LOG") or "3")      # 先頭N件の生サマリをログ（検証用）
BODY_LOG      = 5                                                    # 想定外の返事を、種類ごとに何件までログに残すか
FAIL_FAST     = 20                                                   # 1件も取れないまま、この件数だめなら打ち切る
NO_OK_MINUTES = 15                                                   # 1件も取れないまま、この時間が過ぎたら打ち切る
FAIL_STREAK   = 200                                                  # 途中から続けてこの件数だめなら打ち切る（保存済みは残る）
DRY_RUN       = (os.environ.get("DRY_RUN") or "").strip().lower() in ("1", "true", "yes")  # お試し＝DBに書かない
DRY_RUN_CAP   = 30                                                   # お試しで調べる上限

# ── 1日の上限（クォータ）の設定 ─────────────────────────────────────
# GitHubの無料スケジュールは遅延・取りこぼしが多い。対策としてこのジョブは1日に複数回起動を試み、
# 「直近 MIN_INTERVAL_HOURS 時間に観測した件数」が REVIEW_CAP に届いていれば即終了、
# 届いていなければ残りの枠だけ続きを取る（途中で終わった回の続きが、次の起動に回る）。
JOB_NAME = "review_sweep"
MIN_INTERVAL_HOURS = int(os.environ.get("MIN_INTERVAL_HOURS") or "20")  # 暫定値（環境変数で調整可）
MIN_REMAIN_FRAC = 0.1  # 残り枠が上限のこの割合に満たなければ「今日の分は済み」とみなす
FORCE = (os.environ.get("FORCE") or "").strip().lower() in ("1", "true", "yes")  # 手動で強制実行

REVIEWS_URL = "https://api.steampowered.com/IUserReviewsService/GetAppReviews/v1/"
# 「全体・全言語・全購入種別」の総数を取るための引数（旧 appreviews の all/all/all と同じ意味）。
# purchase_type の既定(0)は Steam 購入のみ＝以前の記録とつながらないので、必ず 1(全部) を渡す。
# 総数は review_type=0(全部) の1ページ目にだけ付く。話題外レビューの除外は既定のまま（旧と同じ）。
REVIEW_PARAMS = {
    "filter": 0,
    "day_range": 0,        # 0 = 期間の制限なし
    "languages": ["all"],
    "review_type": 0,
    "purchase_type": 1,
    "num_per_page": 1,     # 本文は要らないので最小化（0 は 20 と扱われる）
}

_lock = threading.Lock()
_next = [0.0]
_interval = [1.0 / RATE_PER_SEC]
_pause_until = [0.0]     # 429 の後、全ワーカーがここまで新しい通信を始めない
_ok_streak = [0]         # 429 なしで続いた成功の件数

_status = Counter()
_latency = []            # 直近の保存以降の応答時間（秒）
_wait_429 = [0.0]        # 429 で待った時間の合計（秒・全ワーカー合算）
_retry_after = Counter() # 429 の Retry-After ヘッダーの値
_body_logged = Counter() # 想定外の返事をログに残した件数（種類ごと）
_status_lock = threading.Lock()

_deadline = [float("inf")]   # main() が設定する終了時刻（time.monotonic）


def _remaining():
    return _deadline[0] - time.monotonic()


def _throttle():
    """次の通信の順番が来るまで待つ。ロックを持ったまま眠らない（429 の処理を待たせないため）。"""
    while True:
        with _lock:
            now = time.monotonic()
            wait = max(_next[0], _pause_until[0]) - now
            if wait <= 0:
                _next[0] = now + _interval[0]
                return
        if _remaining() <= 0:
            return
        time.sleep(min(wait, max(0.0, _remaining()), 5.0))


def _slow_down(wait):
    """429 が出た。全体を wait 秒止め、速さを半分にする（同じ停止中に重なった 429 では1回だけ）。"""
    with _lock:
        now = time.monotonic()
        if now >= _pause_until[0]:
            _interval[0] = min(_interval[0] * 2, max(1.0 / MIN_RATE, 1.0 / RATE_PER_SEC))
            print(f"[速さ] 429 のため {wait:.0f} 秒止め、毎秒 {1 / _interval[0]:.2f} 件に落とします。")
        _pause_until[0] = max(_pause_until[0], now + wait)
        _ok_streak[0] = 0


def _count_ok():
    with _lock:
        _ok_streak[0] += 1
        if _ok_streak[0] >= RATE_UP_AFTER:
            _ok_streak[0] = 0
            _interval[0] = max(_interval[0] / 1.5, 1.0 / RATE_PER_SEC)


def _note(code):
    with _status_lock:
        _status[code] += 1


def _log_body(kind, appid, detail):
    """想定外の返事を、種類ごとに BODY_LOG 件までログに残す（取得口の変更にすぐ気づくため）。"""
    with _status_lock:
        _body_logged[kind] += 1
        if _body_logged[kind] > BODY_LOG:
            return
    print(f"[想定外] {kind} appid={appid}: {detail}")


def _head(raw):
    return repr(" ".join(raw[:300].decode("utf-8", "replace").split()))


def _timed_open(req):
    """1回の通信。成功・失敗を問わず応答時間を記録する。戻り値 = (最終URL, Content-Type, 本体)。"""
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.geturl(), r.headers.get("Content-Type"), r.read()
    finally:
        with _status_lock:
            _latency.append(time.monotonic() - t0)


def parse_summary(data):
    """GetAppReviews の返事から (種類, 総数) を取り出す。総数 = (好評, 不評, 合計, スコア, 推定0か)。
    Steam Web API は値が 0 の項目を省くことがあるため、欠けた項目は 0 とみなし、足し算が合うかで確かめる。
    総数が丸ごと無いときは、レビューも一致件数も無い場合だけ「0件の作品」とみなす（推定0の印を付ける）。"""
    resp = data.get("response") if isinstance(data, dict) else None
    if not isinstance(resp, dict):
        return "no_response", None
    if not resp:
        return "empty", None       # 知らない appid などで中身が空
    s = resp.get("query_summary")
    if not isinstance(s, dict):
        return "no_summary", None
    vals = [s.get(k) for k in ("total_positive", "total_negative", "total_reviews")]
    if any(v is not None and (isinstance(v, bool) or not isinstance(v, int)) for v in vals):
        return "bad_summary", None
    rs = s.get("review_score")
    rs = rs if isinstance(rs, int) else 0   # 旧APIはスコア無しを 0 で返していた
    if all(v is None for v in vals):
        if resp.get("reviews") or s.get("num_reviews") or resp.get("total_matching"):
            return "no_totals", None
        return "ok", (0, 0, 0, rs, True)
    tp, tn = vals[0] or 0, vals[1] or 0
    tr = vals[2] if vals[2] is not None else tp + tn
    if tp + tn != tr:
        return "bad_summary", None
    return "ok", (tp, tn, tr, rs, False)


def fetch_summary(appid):
    url = REVIEWS_URL + "?" + urllib.parse.urlencode(
        {"input_json": json.dumps(dict(REVIEW_PARAMS, appid=appid), separators=(",", ":"))})
    req = urllib.request.Request(url, headers={"User-Agent": "game-site-review-sweep/0.2"})
    for _ in range(4):
        _throttle()
        if _remaining() <= 0:
            _note("time_up")
            return appid, None
        try:
            final_url, ctype, raw = _timed_open(req)
        except urllib.error.HTTPError as e:
            if e.code == 429:
                _note("429")
                ra = e.headers.get("Retry-After")
                wait = min(int(ra) if (ra or "").isdigit() else 60, 120)
                wait = max(0.0, min(wait, _remaining()))
                with _status_lock:
                    _retry_after[ra or "なし"] += 1
                    _wait_429[0] += wait
                _slow_down(wait)
                continue
            _note("http_%d" % e.code)
            try:
                body = _head(e.read())
            except Exception:
                body = "(本体を読めず)"
            _log_body("http_%d" % e.code, appid, body)
            if e.code >= 500:
                time.sleep(2)
                continue
            return appid, None
        except Exception as e:
            _note("error")
            _log_body("error", appid, f"{type(e).__name__}: {e}")
            time.sleep(2)
            continue
        try:
            data = json.loads(raw)
        except ValueError:
            # JSON でない＝取得口が変わった/閉じた可能性が高い。再試行しても同じなので、すぐ次へ。
            _note("not_json")
            _log_body("not_json", appid, f"最終URL={final_url} 種類={ctype} 先頭={_head(raw)}")
            return appid, None
        kind, summ = parse_summary(data)
        _note(kind)
        if summ is None:
            # レビュー本文・投稿者は公開ログに出さない
            resp = data.get("response") if isinstance(data, dict) else None
            shown = {k: v for k, v in resp.items() if k != "reviews"} if isinstance(resp, dict) else type(data).__name__
            _log_body(kind, appid, str(shown)[:300])
            return appid, None
        _count_ok()
        return appid, summ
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


def last_totals(cur, appids):
    """{appid: 直近の総レビュー数}"""
    cur.execute("SELECT DISTINCT ON (appid) appid, total_reviews FROM review_snapshots "
                "WHERE appid = ANY(%s) ORDER BY appid, recorded_at DESC", (appids,))
    return dict(cur.fetchall())


def write_results(rows):
    """rows = [(appid, 好評, 不評, 合計, スコア, 推定0か)] を保存し、保存した件数を返す。
    推定0（総数が丸ごと省かれた返事）は、以前にレビューがあった作品なら信用せず保存しない（次回また試す）。"""
    if not rows:
        return 0
    conn = psycopg2.connect(DATABASE_URL)
    try:
        with conn, conn.cursor() as cur:
            guessed = [r[0] for r in rows if r[5]]
            if guessed:
                bad = {a for a, t in last_totals(cur, guessed).items() if t > 0}
                if bad:
                    print(f"[保存] 総数の無い返事のうち {len(bad)} 件は、以前レビューがあったため保存しません（例 {sorted(bad)[:5]}）。")
                    rows = [r for r in rows if not (r[5] and r[0] in bad)]
            if not rows:
                return 0
            appids = [r[0] for r in rows]
            rows = [r[:5] for r in rows]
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
            return len(rows)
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
    全滅・連続失敗なら途中で打ち切る。戻り値 = (観測した件数, 保存した件数, 打ち切りの理由 or None)。"""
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
    got, streak, why = 0, 0, None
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
        if summ is None:
            streak += 1
            no_ok = not got and (streak >= FAIL_FAST or time.monotonic() - t0 > NO_OK_MINUTES * 60)
            if why is None and _remaining() > 0 and (no_ok or streak >= FAIL_STREAK):
                if fetch_summary(730)[1] is not None:
                    print(f"[確認] {streak} 件続けて取得に失敗しましたが、CS2 は取れたので続けます。")
                    got, streak = got + 1, 0
                elif _remaining() > 0:
                    why = f"{streak} 件続けて取得に失敗したため打ち切りました（取得口の変更・停止の可能性）"
                    _deadline[0] = time.monotonic()   # 残りのワーカーも新しい観測を始めずに終わる
        else:
            got, streak = got + 1, 0
            tp, tn, tr, rs, _guess = summ
            buf.append((appid,) + summ)
            if shown < SAMPLE_LOG:
                print(f"  sample appid={appid}: total_reviews={tr} (pos={tp}, neg={tn}, score={rs})")
                shown += 1
        if done >= next_save:
            next_save += SAVE_EVERY
            try:
                saved += write_results(buf)
                buf = []
            except psycopg2.Error as e:
                # 一時的な接続断で残りを失わない。持ち越して次の区切りで一緒に保存する。
                print(f"[保存] 失敗（{e}）。{len(buf)} 件を次の区切りへ持ち越します。")
            log_progress(done, len(targets), saved, t0)
    saved += write_results(buf)      # 最後の保存に失敗したら、隠さず失敗で終わる
    log_progress(done, len(targets), saved, t0)
    if why is None and done < len(targets):
        why = f"{MAX_MINUTES:g} 分で区切りました"
    return done, saved, why


def dry_targets(limit):
    """お試し用: 前回の記録と見比べられるよう、レビューの多い作品・少ない作品・0件の作品・未取得の作品を混ぜて選ぶ。"""
    n = max(1, limit // 4)
    base = ("SELECT appid FROM (SELECT DISTINCT ON (appid) appid, total_reviews FROM review_snapshots "
            "WHERE recorded_at > (SELECT max(recorded_at) FROM review_snapshots) - interval '2 days' "
            "ORDER BY appid, recorded_at DESC) t WHERE ")
    picks = []
    conn = psycopg2.connect(DATABASE_URL)
    try:
        with conn, conn.cursor() as cur:
            for q in (base + "total_reviews >= 10000 ORDER BY total_reviews DESC LIMIT %s",
                      base + "total_reviews BETWEEN 1 AND 100 ORDER BY appid LIMIT %s",
                      base + "total_reviews = 0 ORDER BY appid LIMIT %s",
                      "SELECT appid FROM games WHERE last_review_check_at IS NULL ORDER BY appid DESC LIMIT %s"):
                cur.execute(q, (n,))
                picks += [r[0] for r in cur.fetchall()]
            return picks[:limit], last_totals(cur, picks)
    finally:
        conn.close()


def dry_run():
    """お試し: 少ない件数だけ取得口を叩き、前回の記録と並べて表示する。DBには何も書かない。"""
    targets, before = dry_targets(min(REVIEW_CAP, DRY_RUN_CAP))
    print(f"[お試し] {len(targets)} 件を調べます。データベースには書きません。")
    ok = 0
    for a in targets:
        _, summ = fetch_summary(a)
        if summ is None:
            print(f"  appid={a}: 取得できず / 前回={before.get(a, '記録なし')}")
            continue
        ok += 1
        tp, tn, tr, rs, guess = summ
        print(f"  appid={a}: 今回={tr} (好評={tp}, 不評={tn}, score={rs}){' ※総数の項目なし→0件とみなした' if guess else ''}"
              f" / 前回={before.get(a, '記録なし')}")
    print(f"[お試し] 取得できた {ok}/{len(targets)} 件 | 内訳={dict(_status)}")
    if not ok:
        sys.exit("お試し: 1件も取れませんでした。上の [想定外] の行を確認してください。")


def main():
    t0 = time.monotonic()
    _deadline[0] = t0 + MAX_MINUTES * 60
    if DRY_RUN:
        return dry_run()
    limit = remaining_quota()
    if not limit:
        return
    targets = get_targets(limit)
    print(f"今回レビューを観測する対象: {len(targets)} 件 "
          f"(cap={REVIEW_CAP}, active_days={ACTIVE_DAYS}, rest_pct={REST_PCT}, rate={RATE_PER_SEC:g}/s, "
          f"workers={WORKERS}, 最長 {MAX_MINUTES:g} 分)")
    if not targets:
        return

    if SAMPLE_LOG > 0:
        _, ref = fetch_summary(730)  # CS2 を既知の参照に（パラメータ検証用）
        if ref:
            tp, tn, tr, rs, _guess = ref
            print(f"[参照] CS2(730): total_reviews={tr} (pos={tp}, neg={tn}, score={rs}) "
                  f"← Steamストアの『全てのレビュー』件数と概ね一致するか目視確認")
        else:
            print("[参照] CS2(730) の取得に失敗 → パラメータ要再確認")

    done, saved, why = run_sweep(targets, t0)
    if why:
        print(f"[区切り] {why}。残り {len(targets) - done} 件は次の起動が続きから取ります。")
    print(f"取得成功・保存: {saved} 件 / 失敗: {done - saved} 件")
    if not saved:
        # 1件も取れない日を「成功」と記録しない（止まっていることに気づけるように失敗で終える）。
        sys.exit("1件も保存できませんでした。上の [想定外] の行と内訳を確認してください。")
    mark_success()


if __name__ == "__main__":
    main()
