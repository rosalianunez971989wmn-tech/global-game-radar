import asyncio
import json
import logging
import urllib.request
import html
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import aiosqlite
from app.google_play import fetch_google_play

log = logging.getLogger(__name__)

CHANNEL = "@dghghhjav"
BEIJING = ZoneInfo("Asia/Shanghai")
COLLECT_INTERVAL = 3 * 60 * 60
PUBLISH_HOURS = set(range(24))

FEEDS = [
    ("cn", "top-free"),
    ("cn", "top-paid"),
    ("us", "top-free"),
    ("us", "top-paid"),
]


def now_utc():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")



def _apple_json(url):
    import time
    import urllib.error

    request = urllib.request.Request(
        url,
        headers={"User-Agent": "Mozilla/5.0 GlobalGameRadar/1.0"}
    )

    for attempt in range(4):
        try:
            with urllib.request.urlopen(request, timeout=40) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code not in (429, 500, 502, 503, 504) or attempt == 3:
                raise
            log.warning("Apple HTTP %s，重试 %s/3", exc.code, attempt + 1)
        except (urllib.error.URLError, TimeoutError) as exc:
            if attempt == 3:
                raise
            log.warning("Apple网络异常，重试 %s/3：%s", attempt + 1, exc)

        time.sleep((2, 5, 10)[attempt])

    raise RuntimeError("Apple接口重试失败")



def fetch_feed(region, feed_type):
    charts = {
        "top-free": "topfreeapplications",
        "top-paid": "toppaidapplications",
    }

    chart = charts.get(feed_type)
    if not chart:
        raise ValueError(f"不支持的 Apple 榜单类型: {feed_type}")

    feed_url = (
        f"https://itunes.apple.com/{region}/rss/"
        f"{chart}/limit=50/genre=6014/json"
    )

    data = _apple_json(feed_url)
    feed = data.get("feed", {})
    items = feed.get("entry", []) if isinstance(feed, dict) else []

    if not isinstance(items, list):
        raise ValueError("Apple RSS entry 数据结构异常")

    games = []

    for item in items:
        if not isinstance(item, dict):
            continue

        category = item.get("category", {})
        category_attrs = (
            category.get("attributes", {})
            if isinstance(category, dict) else {}
        )

        # 严格限定 Apple Games 分类
        if str(category_attrs.get("im:id", "")) != "6014":
            continue

        app_id = ""
        id_data = item.get("id", {})
        if isinstance(id_data, dict):
            id_attrs = id_data.get("attributes", {})
            if isinstance(id_attrs, dict):
                app_id = str(id_attrs.get("im:id", ""))

        name_data = item.get("im:name", {})
        name = (
            name_data.get("label", "")
            if isinstance(name_data, dict) else ""
        ).strip()

        artist_data = item.get("im:artist", {})
        developer = (
            artist_data.get("label", "")
            if isinstance(artist_data, dict) else ""
        ).strip()

        # link 是列表，取正式 App Store 链接
        app_url = ""
        links = item.get("link", [])
        if isinstance(links, list):
            for link in links:
                if not isinstance(link, dict):
                    continue
                attrs = link.get("attributes", {})
                if (
                    isinstance(attrs, dict)
                    and attrs.get("rel") == "alternate"
                ):
                    app_url = attrs.get("href", "").strip()
                    break

        if not app_url and app_id.isdigit():
            app_url = (
                f"https://apps.apple.com/{region}/app/id{app_id}"
            )

        if not name or not app_url.startswith("https://"):
            continue

        games.append({
            "name": name,
            "url": app_url,
            "developer": developer,
        })

    return feed_url, games


async def collect_once(db_path):
    for region, feed_type in FEEDS:
        source_name = f"apple_{region}_{feed_type}"
        started = now_utc()

        async with aiosqlite.connect(db_path, timeout=30) as db:
            cursor = await db.execute(
                """INSERT INTO collection_runs
                   (source, region, started_at, status)
                   VALUES (?, ?, ?, 'running')""",
                (source_name, region, started)
            )
            run_id = cursor.lastrowid
            await db.commit()

        try:
            source_url, games = await asyncio.to_thread(
                fetch_feed, region, feed_type
            )

            inserted = 0

            async with aiosqlite.connect(db_path, timeout=30) as db:
                for game in games:
                    cursor = await db.execute(
                        """SELECT 1 FROM games
                           WHERE platform = 'ios'
                           AND region = ?
                           AND (url = ? OR
                               (lower(name) = lower(?) AND
                                source_type = 'apple_rss'))
                           LIMIT 1""",
                        (region, game["url"], game["name"])
                    )
                    if await cursor.fetchone():
                        continue

                    description = (
                        "开发者：" + game["developer"]
                        if game["developer"] else "Apple App Store 游戏"
                    )

                    await db.execute(
                        """INSERT INTO games
                           (platform, name, category, url, description,
                            source, status, region, source_type, collected_at)
                           VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?)""",
                        (
                            "ios", game["name"], "iOS游戏",
                            game["url"], description, source_url,
                            region, "apple_rss", now_utc()
                        )
                    )
                    inserted += 1

                await db.execute(
                    """UPDATE collection_runs
                       SET finished_at=?, found_count=?,
                           inserted_count=?, status='success'
                       WHERE id=?""",
                    (now_utc(), len(games), inserted, run_id)
                )
                await db.commit()

            log.info(
                "Apple采集完成 region=%s type=%s found=%s inserted=%s",
                region, feed_type, len(games), inserted
            )

        except Exception as exc:
            log.exception("Apple采集失败：%s", source_name)
            async with aiosqlite.connect(db_path, timeout=30) as db:
                await db.execute(
                    """UPDATE collection_runs
                       SET finished_at=?, status='failed', error=?
                       WHERE id=?""",
                    (now_utc(), str(exc)[:1000], run_id)
                )
                await db.commit()


async def collect_google_play_once(db_path):
    for feed_type in ("top-free", "top-paid"):
        source_name = f"google_play_us_{feed_type}"
        started = now_utc()

        if feed_type == "top-free":
            rank_column = "google_play_free_rank"
            date_column = "google_play_free_date"
            free_rank = None
            free_date = None
            paid_rank = None
            paid_date = None
        else:
            rank_column = "google_play_paid_rank"
            date_column = "google_play_paid_date"
            free_rank = None
            free_date = None
            paid_rank = None
            paid_date = None

        async with aiosqlite.connect(db_path, timeout=30) as db:
            cursor = await db.execute(
                """INSERT INTO collection_runs
                   (source, region, started_at, status)
                   VALUES (?, 'us', ?, 'running')""",
                (source_name, started)
            )
            run_id = cursor.lastrowid
            await db.commit()

        try:
            source_url, games = await asyncio.to_thread(
                fetch_google_play, "us", feed_type
            )

            inserted = 0
            updated = 0

            async with aiosqlite.connect(db_path, timeout=30) as db:
                for game in games:
                    game_rank = game["rank"]
                    game_date = game["chart_date"]

                    if feed_type == "top-free":
                        free_rank = game_rank
                        free_date = game_date
                        paid_rank = None
                        paid_date = None
                    else:
                        free_rank = None
                        free_date = None
                        paid_rank = game_rank
                        paid_date = game_date

                    cursor = await db.execute(
                        """SELECT id, package_id FROM games
                           WHERE platform = 'android'
                           AND region = 'us'
                           AND (
                               package_id = ?
                               OR url = ?
                               OR (
                                   lower(name) = lower(?)
                                   AND source_type = 'google_play'
                               )
                           )
                           LIMIT 1""",
                        (
                            game["package"],
                            game["url"],
                            game["name"]
                        )
                    )
                    existing = await cursor.fetchone()

                    description_parts = []
                    if game.get("developer"):
                        description_parts.append(
                            "开发者：" + game["developer"]
                        )
                    if game.get("description"):
                        description_parts.append(game["description"])

                    description = (
                        "\n".join(description_parts)
                        if description_parts else "Google Play 海外游戏"
                    )

                    collected_at = now_utc()

                    if existing:
                        await db.execute(
                            f"""UPDATE games
                                SET package_id = COALESCE(package_id, ?),
                                    {rank_column} = ?,
                                    {date_column} = ?,
                                    rank = ?,
                                    chart_date = ?,
                                    description = ?,
                                    source = ?,
                                    collected_at = ?
                                WHERE id = ?""",
                            (
                                game["package"],
                                game_rank,
                                game_date,
                                game_rank,
                                game_date,
                                description,
                                source_url,
                                collected_at,
                                existing[0]
                            )
                        )
                        updated += 1
                    else:
                        await db.execute(
                            """INSERT INTO games
                               (platform, name, category, url, description,
                                source, status, region, source_type,
                                collected_at, package_id, rank, chart_date,
                                google_play_free_rank, google_play_free_date,
                                google_play_paid_rank, google_play_paid_date)
                               VALUES (
                                   'android', ?, 'Android游戏', ?, ?, ?,
                                   'pending', 'us', 'google_play', ?,
                                   ?, ?, ?, ?, ?, ?, ?
                               )""",
                            (
                                game["name"],
                                game["url"],
                                description,
                                source_url,
                                collected_at,
                                game["package"],
                                game_rank,
                                game_date,
                                free_rank,
                                free_date,
                                paid_rank,
                                paid_date
                            )
                        )
                        inserted += 1

                await db.execute(
                    """UPDATE collection_runs
                       SET finished_at=?, found_count=?,
                           inserted_count=?, status='success'
                       WHERE id=?""",
                    (now_utc(), len(games), inserted, run_id)
                )
                await db.commit()

            log.info(
                "Google Play采集完成 region=us type=%s "
                "found=%s inserted=%s updated=%s",
                feed_type, len(games), inserted, updated
            )

        except Exception as exc:
            log.exception("Google Play采集失败：%s", source_name)
            async with aiosqlite.connect(db_path, timeout=30) as db:
                await db.execute(
                    """UPDATE collection_runs
                       SET finished_at=?, status='failed', error=?
                       WHERE id=?""",
                    (now_utc(), str(exc)[:1000], run_id)
                )
                await db.commit()


async def google_play_collect_loop(db_path):
    while True:
        try:
            log.info("开始 Google Play 美国区自动采集")
            await collect_google_play_once(db_path)
        except Exception:
            log.exception("Google Play采集任务异常")

        await asyncio.sleep(COLLECT_INTERVAL)


async def collect_loop(db_path):
    while True:
        try:
            log.info("开始 Apple App Store 自动采集")
            await collect_once(db_path)
        except Exception:
            log.exception("采集任务异常")
        await asyncio.sleep(COLLECT_INTERVAL)


async def publish_once(bot, db_path):
    now = datetime.now(BEIJING)

    async with aiosqlite.connect(db_path, timeout=30) as db:
        cursor = await db.execute(
            """SELECT id, platform, name, category, url,
                      description, region, developer, detail_description,
                      rating, rating_count, price, currency, installs,
                      content_rating, name_zh, description_zh
               FROM games
               WHERE status='approved'
                 AND published_at IS NULL
                 AND (
                     COALESCE(zh_status, 'pending') IN ('success', 'partial')
                     OR (
                         approved_at IS NOT NULL
                         AND julianday('now') >= julianday(approved_at, '+24 hours')
                     )
                 )
                 AND (
                     platform NOT IN ('android', 'ios')
                     OR detail_status='success'
                 )
                 AND NOT EXISTS (
                     SELECT 1 FROM publish_log p
                     WHERE p.game_id=games.id
                       AND p.channel=?
                       AND p.status='published'
                 )
               ORDER BY id ASC LIMIT 1""",
            (CHANNEL,)
        )
        game = await cursor.fetchone()

    if not game:
        return False

    (
        gid, platform, name, category, url, description, region,
        developer, detail_description, rating, rating_count,
        price, currency, installs, content_rating, name_zh,
        description_zh
    ) = game

    region_name = {
        "cn": "中国区",
        "global": "海外区",
        "us": "美国区",
    }.get(region, "地区待确认")

    clean_url = str(url or "").strip()
    game_link = (
        f'<a href="{html.escape(clean_url, quote=True)}">打开游戏</a>'
        if clean_url else "暂无游戏链接"
    )

    name_zh_clean = str(name_zh or "").strip()
    display_name = name_zh_clean or str(name or "未命名游戏")
    if name_zh_clean and name and name_zh_clean != str(name).strip():
        display_name = f"{name_zh_clean}（{str(name).strip()}）"

    lines = [
        f"<b>{html.escape(display_name)}</b>",
        "",
        f"平台：{html.escape(str(platform or '未知'))}",
        f"地区：{html.escape(region_name)}",
        f"分类：{html.escape(str(category or '游戏'))}",
    ]

    if developer:
        lines.append(f"开发商：{html.escape(str(developer))}")
    if rating is not None:
        lines.append(f"评分：{float(rating):.1f}")
    if rating_count:
        lines.append(f"评价数：{int(rating_count)}")
    if installs:
        lines.append(f"安装量：{html.escape(str(installs))}")
    if price is not None:
        price_text = "免费" if float(price) == 0 else f"{price} {currency or ''}"
        lines.append(f"价格：{html.escape(price_text)}")
    if content_rating:
        lines.append(f"内容分级：{html.escape(str(content_rating))}")

    detail_text = (
        str(description_zh).strip()
        if description_zh and str(description_zh).strip()
        else detail_description or description or "暂无介绍"
    )
    lines.extend([
        "",
        "游戏介绍：",
        html.escape(str(detail_text)[:1800]),
        "",
        game_link,
    ])
    message = "\n".join(lines)

    try:
        sent = await bot.send_message(
            CHANNEL, message, parse_mode="HTML",
            disable_web_page_preview=False
        )

        async with aiosqlite.connect(db_path, timeout=30) as db:
            await db.execute(
                """INSERT INTO publish_log
                   (game_id, channel, message_id, published_at, status)
                   VALUES (?, ?, ?, ?, 'published')""",
                (gid, CHANNEL, sent.message_id, now_utc())
            )
            await db.execute(
                "UPDATE games SET published_at=? WHERE id=?",
                (now_utc(), gid)
            )
            await db.commit()

        log.info("群组发布成功 game_id=%s message_id=%s",
                 gid, sent.message_id)
        return True

    except Exception as exc:
        log.exception("群组发布失败 game_id=%s", gid)
        async with aiosqlite.connect(db_path, timeout=30) as db:
            await db.execute(
                """INSERT INTO publish_log
                   (game_id, channel, published_at, status, error)
                   VALUES (?, ?, ?, 'failed', ?)""",
                (gid, CHANNEL, now_utc(), str(exc)[:1000])
            )
            await db.commit()
        return False


async def publish_loop(bot, db_path):
    while True:
        try:
            now_utc = datetime.now(timezone.utc)
            hour_start = now_utc.replace(
                minute=0, second=0, microsecond=0
            ).isoformat()

            async with aiosqlite.connect(db_path, timeout=30) as db:
                cursor = await db.execute(
                    """
                    SELECT
                        (
                            SELECT COUNT(*)
                            FROM publish_log
                            WHERE channel=?
                              AND status='published'
                              AND published_at >= ?
                        ),
                        (
                            SELECT MAX(published_at)
                            FROM publish_log
                            WHERE channel=?
                        )
                    """,
                    (CHANNEL, hour_start, CHANNEL)
                )
                count, last_attempt = await cursor.fetchone()

            count = int(count or 0)
            ready = True

            if last_attempt:
                last_dt = datetime.fromisoformat(last_attempt)
                ready = (
                    now_utc - last_dt
                ).total_seconds() >= 360

            if count < 10 and ready:
                success = await publish_once(bot, db_path)

                if success:
                    log.info(
                        "本小时群组发布进度：%s/10",
                        count + 1
                    )
                else:
                    log.info("本次没有发布成功或暂无待发布游戏")

        except Exception:
            log.exception("自动发布任务异常")

        await asyncio.sleep(5)
