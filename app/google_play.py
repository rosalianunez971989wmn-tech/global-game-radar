import json
import logging
import urllib.request
import urllib.parse
from urllib.error import HTTPError

log = logging.getLogger(__name__)

COUNT = 200

CHARTS = {
    "top-free": "free",
    "top-paid": "paid",
}


def fetch_google_play(country="us", feed_type="top-free"):
    country = country.lower()

    if country != "us":
        raise ValueError(f"暂不支持的国家: {country}")

    if feed_type not in CHARTS:
        raise ValueError(f"不支持的榜单类型: {feed_type}")

    chart = CHARTS[feed_type]

    chart_url = (
        f"https://pastcharts.com/charts/google-play/"
        f"{country}/{chart}/games/data.json"
    )

    request = urllib.request.Request(
        chart_url,
        headers={
            "User-Agent": "GlobalGameRadar/1.0",
            "Accept": "application/json",
        },
    )

    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            data = json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        log.error(
            "PastCharts请求失败 country=%s chart=%s HTTP=%s",
            country, chart, exc.code
        )
        raise

    if str(data.get("store", "")).strip().casefold().replace(" ", "-") != "google-play":
        raise RuntimeError("数据来源不是 Google Play")

    if data.get("country") != country:
        raise RuntimeError("返回国家与请求国家不一致")

    if str(data.get("category", "")).lower() != "games":
        raise RuntimeError("返回数据不是游戏分类")

    if data.get("chart") != chart:
        raise RuntimeError("返回榜单类型不匹配")

    chart_date = data.get("date")
    apps = data.get("apps")

    if not chart_date or not isinstance(apps, list):
        raise RuntimeError("PastCharts返回数据结构异常")

    if len(apps) < 20:
        raise RuntimeError(f"游戏榜记录不足20条: {len(apps)}")

    games = []

    for app in apps[:COUNT]:
        package = app.get("id")
        name = app.get("name")
        rank = app.get("rank")

        if not package or not name or not isinstance(rank, int):
            continue

        games.append({
            "rank": rank,
            "name": name.strip(),
            "package": package,
            "developer": app.get("developer") or "",
            "rating": None,
            "chart_date": chart_date,
            "url": (
                "https://play.google.com/store/apps/details"
                f"?id={urllib.parse.quote(package)}"
            ),
            "description": (
                f"Google Play美国区游戏"
                f"{'免费榜' if chart == 'free' else '付费榜'}"
                f"｜排名：{rank}"
                f"｜榜单日期：{chart_date}"
                f"｜上期排名：{app.get('previousRank', '未知')}"
            ),
        })

    games.sort(key=lambda item: item["rank"])

    if len(games) < 20:
        raise RuntimeError(f"有效游戏数据不足: {len(games)}")

    log.info(
        "PastCharts采集成功 country=%s chart=%s date=%s count=%s",
        country, chart, chart_date, len(games)
    )

    return chart_url, games
