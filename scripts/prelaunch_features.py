"""
発売前シグナルの共有定義（学習=prelaunch_model.py と 推論=export_upcoming.py で同一の特徴量を使うための単一の源）
================================================================
なぜ共有するか：学習（過去）と推論（現在）で特徴量の定義がズレると予測が壊れる（train/serve skew）。
  だから「どのSQLでどの数字を取るか」「どう区切るか（bucket）」「どう合算するか（score）」を **1ファイルに固定**。

出せる数字（すべて自前観測・ToUクリーン・as-of＝基準時刻より前だけを見る）：
  demo_ccu        体験版の同時接続（＝体験版が実際に遊ばれている）
  twitch_peak     Twitchの最大同時視聴者（＝配信での注目）
  streamers       この作品を配信した配信者の数（＝配信の広がり）
  news_count      公式告知の本数（＝話題の活発さ・種別/本数のみ、本文は取らない）
  dev_best_peak   開発元の“他の作品”の過去最高同時接続（＝作り手の実績。DB全体を横断＝総合相関の核）
  dev_best_reviews開発元の“他の作品”の最大レビュー数（＝作り手の到達度）
  web_news        世界の多言語ニュース記事数（GDELT・地域中立。web_mentions の最新スナップショット）
  web_views       全言語版Wikipediaの直近ページビュー合計（実際の閲覧＝世界の関心。地域に偏らない実閲覧の総量。同上）
  web_reach       言語版Wikipediaの数（Wikidata sitelinks・言語横断の世界的知名度。同上）
  is_free         無料か（跳ねの出方が異なる）
  genre           ジャンルの過去命中率（学習時に算出したものを使う）

★web_* は別テーブル web_mentions（分離・追記のみ）を **最新スナップショットで as-of 参照**する。
  テーブルが無い/収集前は自動で none（NULL）＝無影響（feature_sql の web_ok で切替）。収集が貯まると学習が自動で重みを付ける。

★思想：跳ねは「予測」する。ただし数字は**自社の過去実績で較正**した確率＝当てずっぽうではない。
  外れうることは明示し、材料が薄い作品は自動的に控えめ（基準確率）に寄る。
"""

import math
import os

# 特徴量の順序（SQLの並びと一致させる）。genre はSQLではなくPython側で算出（学習した命中率が要るため）。
# web_news / web_reach は web_mentions（分離テーブル）由来。テーブルが無ければ NULL＝none で無影響（自動フォールバック）。
SQL_FEATURES = ["demo_ccu", "twitch_peak", "streamers", "news_count",
                "web_news", "web_views", "web_reach", "dev_best_peak", "dev_best_reviews", "is_free"]
FEATURE_NAMES = SQL_FEATURES + ["genre"]

# 窓（日数）。基準時刻 asof より前の直近この日数を見る。
DEMO_WIN = 14
TW_WIN = 30
NEWS_WIN = 90

# Features excluded from learning (env EXCLUDE_FEATURES, comma separated; default empty = unchanged behaviour).
# An excluded feature always falls into its "none" bucket, so it gets weight 0 and never appears as a factor.
# Raw values (e.g. twitch_peak in upcoming.json) are still exported as before. Only SQL features whose
# baseline bucket is "none" may be excluded (is_free / genre are not supported).
EXCLUDABLE = {"demo_ccu", "twitch_peak", "streamers", "news_count", "web_news", "web_views", "web_reach",
              "dev_best_peak", "dev_best_reviews"}
EXCLUDED_FEATURES = {x.strip() for x in (os.environ.get("EXCLUDE_FEATURES") or "").split(",")
                     if x.strip() in EXCLUDABLE}


def web_mentions_exists(cur):
    """web_mentions（分離テーブル）が存在するかを to_regclass で判定。存在すれば web_* 特徴量を有効化。
    未作成（収集前）でも読み取り専用クエリを壊さないための安全弁＝呼び出し側は結果を feature_sql(web_ok=) に渡す。"""
    cur.execute("SELECT to_regclass('public.web_mentions')")
    return cur.fetchone()[0] is not None


def cte_prelude():
    """重い開発元横断を速くするための前計算 CTE（両クエリの WITH 先頭に置く）。
    - peak_by_app / reviews_by_app：appidごとの最高CCU・最大レビューを1回で集計（相関サブクエリの再スキャンを排除）。
    - game_dev：jsonb配列の開発元名を1行1件に展開＝開発元名(text)の等値結合にできる（?| の総当たりを回避＝高速）。
    ※ dev_best_* は前計算 peak/reviews の“全期間の最大”を使う軽い近似（as-of は first_rec<asof で近似）。
       厳密 as-of の検証は prelaunch_backtest.py（開発元特徴なし）を正直の基準として別に持つ。"""
    return """
peak_by_app AS (
  SELECT appid, max(player_count) AS peak, min(recorded_at) AS first_rec
  FROM player_counts GROUP BY appid
),
reviews_by_app AS (
  SELECT appid, max(total_reviews) AS max_reviews, min(recorded_at) AS first_rec
  FROM review_snapshots GROUP BY appid
),
game_dev AS (
  SELECT g0.appid, d.dev
  FROM games g0, LATERAL jsonb_array_elements_text(g0.developers) AS d(dev)
  WHERE jsonb_typeof(g0.developers) = 'array'
)"""


def dev_best_cte(self_from, asof_expr, name="dev_best"):
    """開発元の実績（他作品の過去最高CCU・最大レビュー）を **1パスの集合演算** で全対象分まとめて算出する CTE。
    相関サブクエリ（対象×game_dev の総当たり）を避けて高速化。as-of は FILTER(WHERE first_rec < asof) で per-row に効かせる。
    self_from: (appid, asof用列) を持つCTE/サブクエリ名。asof_expr: s.release_date / now() 等の時刻式。"""
    return f"""{name} AS (
  SELECT s.appid,
         max(pb.peak)        FILTER (WHERE pb.first_rec < {asof_expr}) AS dev_best_peak,
         max(rb.max_reviews) FILTER (WHERE rb.first_rec < {asof_expr}) AS dev_best_reviews
  FROM {self_from} s
  JOIN game_dev sd ON sd.appid = s.appid
  JOIN game_dev od ON od.dev = sd.dev AND od.appid <> s.appid
  LEFT JOIN peak_by_app    pb ON pb.appid = od.appid
  LEFT JOIN reviews_by_app rb ON rb.appid = od.appid
  GROUP BY s.appid
)"""


# GDELT の値は「取得時点から直近1週間」の記事数。古いスナップショットは別の週の話なので as-of に使わない
# （2026-10 に定時収集を止めたため、これが無いと最後の値が推論で使われ続ける）。
GDELT_FRESH_DAYS = 8

# Which web_mentions source each web feature reads (stage 2 of the AppID switch, 1015-2144-G9).
# "name" = the original name-search sources (default = unchanged behaviour).
# "appid" = the Steam AppID (Wikidata P1733) sources written by web_mentions_sweep / web_backfill (BACKFILL_SOURCE=appid).
# env WEB_VIEWS_SOURCE / WEB_REACH_SOURCE. Unknown values fall back to "name" (the conservative side).
# Undo = remove the two env lines; nothing in the repository sets them by default.
WEB_SOURCE_KEYS = {
    "web_views": {"name": "wikipedia_pageviews", "appid": "wikipedia_pageviews_appid"},
    "web_reach": {"name": "wikidata_sitelinks", "appid": "wikidata_sitelinks_appid"},
}


def _source_choice(env_name):
    v = (os.environ.get(env_name) or "name").strip().lower()
    return v if v in ("name", "appid") else "name"


# Mutable on purpose (like EXCLUDED_FEATURES) so a shadow comparison can switch it temporarily.
WEB_SOURCE = {"web_views": _source_choice("WEB_VIEWS_SOURCE"),
              "web_reach": _source_choice("WEB_REACH_SOURCE")}


def web_source_key(feature):
    """The web_mentions.source value read for feature ('web_views' or 'web_reach') under the current WEB_SOURCE."""
    return WEB_SOURCE_KEYS[feature][WEB_SOURCE[feature]]


def web_feature_sql(asof, web_ok):
    """web_mentions（分離テーブル）から web_news/web_reach を **asof より前の最新スナップショット**で as-of 参照する列。
    web_ok=False（テーブル未作成/収集前）のときは NULL 列を返す＝どのバケットも none 扱いで無影響（読み取り専用の他クエリを壊さない）。
    ※ web_mentions は (appid, recorded_at DESC) の索引つき。source 別に最新1件を引くだけ＝軽い。"""
    if not web_ok:
        return ("      NULL::bigint AS web_news,\n"
                "      NULL::bigint AS web_views,\n"
                "      NULL::bigint AS web_reach")
    return f"""      (SELECT wm.mentions FROM web_mentions wm
        WHERE wm.appid = g.appid AND wm.source = 'gdelt' AND wm.recorded_at < {asof}
          AND wm.recorded_at >= {asof} - interval '{GDELT_FRESH_DAYS} days'
        ORDER BY wm.recorded_at DESC LIMIT 1) AS web_news,
      (SELECT wm.mentions FROM web_mentions wm
        WHERE wm.appid = g.appid AND wm.source = '{web_source_key("web_views")}' AND wm.recorded_at < {asof}
        ORDER BY wm.recorded_at DESC LIMIT 1) AS web_views,
      (SELECT wm.mentions FROM web_mentions wm
        WHERE wm.appid = g.appid AND wm.source = '{web_source_key("web_reach")}' AND wm.recorded_at < {asof}
        ORDER BY wm.recorded_at DESC LIMIT 1) AS web_reach"""


def feature_sql(asof, demo_win=DEMO_WIN, tw_win=TW_WIN, news_win=NEWS_WIN, web_ok=False):
    """asof（SQLの時刻式：学習では g.release_date、推論では now()）より前だけを見る“軽い（appid索引で引ける）”特徴量列を返す。
    開発元特徴（dev_best_peak/dev_best_reviews）は重いので feature_sql には含めず dev_best_cte で別途集合演算し、
    外側で LEFT JOIN dev_best db → db.dev_best_peak, db.dev_best_reviews を SELECT に足すこと。
    web_ok：web_mentions テーブルが存在するとき True（呼び出し側が to_regclass で判定して渡す）。False なら web_* は NULL。
    外側は必ず `g` エイリアスを、クエリ先頭に cte_prelude() を置くこと。"""
    return f"""
      (SELECT max(pc.player_count) FROM player_counts pc
         JOIN games dg ON dg.appid = pc.appid AND dg.fullgame_appid = g.appid
        WHERE pc.recorded_at < {asof} AND pc.recorded_at >= {asof} - make_interval(days => {demo_win})) AS demo_ccu,
      (SELECT max(ts.viewers) FROM twitch_snapshots ts
        WHERE ts.appid = g.appid AND ts.recorded_at < {asof} AND ts.recorded_at >= {asof} - make_interval(days => {tw_win})) AS twitch_peak,
      (SELECT count(DISTINCT sa.twitch_user_id) FROM streamer_activity sa
        WHERE sa.appid = g.appid AND sa.recorded_at < {asof} AND sa.recorded_at >= {asof} - make_interval(days => {tw_win})) AS streamers,
      (SELECT count(*) FROM announcements a
        WHERE a.appid = g.appid AND a.published_at < {asof} AND a.published_at >= {asof} - make_interval(days => {news_win})) AS news_count,
{web_feature_sql(asof, web_ok)},
      g.is_free AS is_free
    """


def bucketize(name, v, genre_rates=None, base=None):
    """特徴量の値を数個の区切り（bucket）に落とす。学習・推論で同じ関数を使う＝定義を固定。"""
    if name in EXCLUDED_FEATURES:
        return "none"
    if name == "demo_ccu":
        if v is None or v <= 0: return "none"
        if v < 50: return "low"
        if v < 500: return "mid"
        return "high"
    if name == "twitch_peak":
        if v is None or v <= 0: return "none"
        if v < 100: return "low"
        if v < 1000: return "mid"
        return "high"
    if name == "streamers":
        if v is None or v <= 0: return "none"
        if v < 5: return "low"
        return "high"
    if name == "news_count":
        if v is None or v <= 0: return "none"
        if v < 3: return "low"
        return "high"
    if name == "dev_best_peak":
        if v is None or v <= 0: return "none"
        if v < 1000: return "low"
        if v < 10000: return "mid"
        return "high"
    if name == "dev_best_reviews":
        if v is None or v <= 0: return "none"
        if v < 1000: return "low"
        return "high"
    if name == "web_news":
        # 世界の多言語ニュース記事数（GDELT・0..250）。まだ話題ゼロ〜大きく報じられている まで。
        if v is None or v <= 0: return "none"
        if v < 5: return "low"
        if v < 25: return "mid"
        return "high"
    if name == "web_views":
        # 全言語版Wikipediaの直近ページビュー合計（実閲覧＝関心）。無名〜世界的に読まれている まで。
        if v is None or v <= 0: return "none"
        if v < 2000: return "low"
        if v < 20000: return "mid"
        return "high"
    if name == "web_reach":
        # 言語版Wikipediaの数（0..~40）。世界的知名度の広がり。
        if v is None or v <= 0: return "none"
        if v < 3: return "low"
        if v < 8: return "mid"
        return "high"
    if name == "is_free":
        return "free" if v else "paid"
    if name == "genre":
        # v は genres(リスト)。学習した per-genre 命中率の最大を base と比べて区切る。
        if not v or not genre_rates or not base or base <= 0:
            return "na"
        best = 0.0
        for gname in v:
            r = genre_rates.get(gname)
            if r and r.get("rate") is not None:
                best = max(best, r["rate"])
        if best <= 0: return "na"
        lift = best / base
        if lift < 0.8: return "cold"
        if lift < 1.5: return "warm"
        return "hot"
    return "na"


def logit(p):
    p = min(max(p, 1e-6), 1 - 1e-6)
    return math.log(p / (1 - p))


def sigmoid(x):
    if x >= 0:
        z = math.exp(-x); return 1 / (1 + z)
    z = math.exp(x); return z / (1 + z)


def score(model, sql_values, genres):
    """model（prelaunch_model.json）と 特徴量の生値 dict を受け、跳ね確率と寄与内訳を返す。
    sql_values: {name: value}（SQL_FEATURES 分）。genres: リスト。
    返り値: {"prob": float, "base": float, "factors": [{name, bucket, woe, dir}], "active": int}"""
    base = model.get("base_rate") or 0.0
    woe = model.get("woe") or {}
    genre_rates = model.get("genre_rates") or {}
    # kind=lr（ロジスティック回帰・MODEL_KIND=lr で学習）のときは切片から始める。woe 欄には同じ形
    # （特徴量→bucket→重み）で回帰係数が入っている＝以降の合算・内訳の出し方は共通。kind が無ければ従来（nb）。
    if model.get("kind") == "lr" and model.get("intercept") is not None:
        lg = float(model["intercept"])
    else:
        lg = logit(base)
    factors = []
    active = 0
    for name in FEATURE_NAMES:
        if name == "genre":
            b = bucketize("genre", genres, genre_rates=genre_rates, base=base)
        else:
            b = bucketize(name, sql_values.get(name))
        w = ((woe.get(name) or {}).get(b))
        if w is None:
            w = 0.0
        lg += w
        # 「材料あり」＝none/na/paid 以外
        is_active = b not in ("none", "na", "paid")
        if is_active:
            active += 1
        if abs(w) >= 0.01:
            factors.append({"name": name, "bucket": b, "woe": round(w, 4),
                            "dir": "up" if w > 0 else "down"})
    prob = sigmoid(lg)
    factors.sort(key=lambda f: abs(f["woe"]), reverse=True)
    return {"prob": prob, "base": base, "factors": factors, "active": active}
