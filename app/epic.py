import asyncio
import json
import logging
import re
import urllib.request
from datetime import datetime, timezone

import aiosqlite

log = logging.getLogger(__name__)

EPIC_API = (
    "https://store-site-backend-static.ak.epicgames.com/"
    "freeGamesPromotions?locale=en-US&country=US&allowCountries=US"
)
EPIC_INTERVAL = 3 * 60 * 60
EPIC_ZH_API = (
    "https://store-site-backend-static.ak.epicgames.com/"
    "freeGamesPromotions?locale=zh-CN&country=US&allowCountries=US"
)
EPIC_ZH_INTERVAL = 6 * 60 * 60
EPIC_ZH_BATCH_SIZE = 10


def contains_chinese(value):
    return bool(re.search(r"[\u3400-\u4dbf\u4e00-\u9fff]", str(value or "")))




def now_utc():
    return datetime.now(timezone.utc).isoformat()


def fetch_epic_games():
    req = urllib.request.Request(
        EPIC_API,
        headers={"User-Agent": "Mozilla/5.0"},
    )
    with urllib.request.urlopen(req, timeout=35) as response:
        data = json.loads(response.read().decode("utf-8"))

    elements = (
        data.get("data", {})
        .get("Catalog", {})
        .get("searchStore", {})
        .get("elements", [])
    )
    if not isinstance(elements, list):
        raise RuntimeError("Epic商品列表格式异常")
    return elements


def fetch_epic_games_zh():
    req = urllib.request.Request(
        EPIC_ZH_API,
        headers={"User-Agent": "Mozilla/5.0"},
    )
    with urllib.request.urlopen(req, timeout=35) as response:
        data = json.loads(response.read().decode("utf-8"))

    elements = (
        data.get("data", {})
        .get("Catalog", {})
        .get("searchStore", {})
        .get("elements", [])
    )
    if not isinstance(elements, list):
        raise RuntimeError("Epic中文商品列表格式异常")
    return elements


def parse_date(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None


def promotion_windows(groups):
    result = []
    for group in groups or []:
        for offer in group.get("promotionalOffers") or []:
            start = parse_date(offer.get("startDate"))
            end = parse_date(offer.get("endDate"))
            setting = offer.get("discountSetting") or {}
            if start and end:
                result.append((start, end, setting))
    return result


def classify_game(item, now):
    if item.get("offerType") != "BASE_GAME":
        return None

    price = (item.get("price") or {}).get("totalPrice") or {}
    original = price.get("originalPrice")
    discounted = price.get("discountPrice")

    if original is None or discounted is None:
        return None

    try:
        original = int(original)
        discounted = int(discounted)
    except (ValueError, TypeError):
        return None

    # 排除原本就是免费游玩的游戏。
    if original <= 0:
        return None

    promotions = item.get("promotions") or {}

    current = promotion_windows(
        promotions.get("promotionalOffers")
    )
    upcoming = promotion_windows(
        promotions.get("upcomingPromotionalOffers")
    )

    for start, end, setting in current:
        if start <= now <= end and discounted == 0:
            return "限时免费", start, end

    future_free = [
        (start, end)
        for start, end, setting in upcoming
        if start > now
        and setting.get("discountPercentage") == 100
    ]

    if future_free:
        start, end = min(future_free, key=lambda x: x[0])
        return "即将免费", start, end

    return None


def get_image(item):
    images = item.get("keyImages") or []
    priorities = (
        "DieselStoreFrontWide",
        "OfferImageWide",
        "Thumbnail",
        "DieselStoreFront",
    )
    for image_type in priorities:
        for image in images:
            if image.get("type") == image_type and image.get("url"):
                return image["url"]
    for image in images:
        if image.get("url"):
            return image["url"]
    return None


async def collect_epic_once(db_path):
    started = now_utc()
    chart_date = datetime.now(timezone.utc).date().isoformat()
    now = datetime.now(timezone.utc)

    # Epic促销生命周期字段迁移
    async with aiosqlite.connect(db_path, timeout=30) as db:
        cursor = await db.execute("PRAGMA table_info(games)")
        columns = {row[1] for row in await cursor.fetchall()}

        for name in ("promotion_status", "promotion_start", "promotion_end"):
            if name not in columns:
                await db.execute(f"ALTER TABLE games ADD COLUMN {name} TEXT")

        cursor = await db.execute(
            """SELECT id, description, category
               FROM games
               WHERE source_type='epic'
                 AND (promotion_start IS NULL OR promotion_end IS NULL)"""
        )

        for game_id, description, category in await cursor.fetchall():
            match = re.search(
                r"促销时间：(.+?) 至 (.+?)(?:｜|$)",
                description or "",
            )
            if not match:
                continue

            try:
                start = datetime.fromisoformat(match.group(1))
                end = datetime.fromisoformat(match.group(2))
            except ValueError:
                continue

            # 统一转换为UTC，避免不同时区偏移导致比较错误
            if start.tzinfo is None:
                start = start.replace(tzinfo=timezone.utc)
            else:
                start = start.astimezone(timezone.utc)

            if end.tzinfo is None:
                end = end.replace(tzinfo=timezone.utc)
            else:
                end = end.astimezone(timezone.utc)

            if end <= now:
                status = "expired"
            elif category == "即将免费" and start > now:
                status = "upcoming"
            else:
                status = "active"

            await db.execute(
                """UPDATE games
                   SET promotion_start=?, promotion_end=?,
                       promotion_status=?
                   WHERE id=?""",
                (start.isoformat(), end.isoformat(), status, game_id),
            )

        await db.commit()

    async with aiosqlite.connect(db_path, timeout=30) as db:
        cursor = await db.execute(
            """INSERT INTO collection_runs
               (source, region, started_at, status)
               VALUES ('epic_us_free', 'us', ?, 'running')""",
            (started,),
        )
        run_id = cursor.lastrowid
        await db.commit()

    inserted = 0
    updated = 0
    found = 0

    try:
        elements = await asyncio.to_thread(fetch_epic_games)

        async with aiosqlite.connect(db_path, timeout=30) as db:
            await db.execute(
                """UPDATE games
                   SET promotion_status='expired'
                   WHERE source_type='epic'
                     AND promotion_end IS NOT NULL
                     AND datetime(promotion_end) <= datetime(?)
                     AND promotion_status != 'expired'""",
                (now.isoformat(),),
            )

            for item in elements:
                classification = classify_game(item, now)
                if not classification:
                    continue

                title = item.get("title")
                epic_id = item.get("id")
                namespace = item.get("namespace")

                if not title or not epic_id or not namespace:
                    continue

                found += 1
                category, start, end = classification

                slug = item.get("urlSlug")
                url = (
                    f"https://store.epicgames.com/en-US/p/{slug}"
                    if slug else
                    f"https://store.epicgames.com/en-US/"
                )

                price_info = (
                    item.get("price", {}).get("totalPrice", {})
                )
                decimals = (
                    price_info.get("currencyInfo", {}).get("decimals", 2)
                )
                price_value = price_info.get("discountPrice")
                price = (
                    int(price_value) / (10 ** int(decimals))
                    if price_value is not None else None
                )

                developer = None

                description = (
                    f"Epic Games Store 美国区｜{category}"
                    f"｜促销时间：{start.isoformat()} 至 {end.isoformat()}"
                    f"｜商品ID：{epic_id}"
                )

                detail_text = item.get("description") or ""
                icon_url = get_image(item)
                collected_at = now_utc()

                cursor = await db.execute(
                    """SELECT id FROM games
                       WHERE platform='pc'
                         AND source_type='epic'
                         AND package_id=?
                       LIMIT 1""",
                    (epic_id,),
                )
                existing = await cursor.fetchone()

                if existing:
                    await db.execute(
                        """UPDATE games
                           SET name=?, category=?, url=?,
                               description=?, source=?,
                               region='us', collected_at=?,
                               promotion_status=?, promotion_start=?,
                               promotion_end=?,
                               developer=COALESCE(NULLIF(?, ''), developer),
                               detail_description=COALESCE(NULLIF(?, ''), detail_description),
                               price=?, currency='USD',
                               icon_url=COALESCE(?, icon_url),
                               detail_status='success',
                               detail_updated_at=?,
                               epic_namespace=?
                           WHERE id=?""",
                        (
                            title, category, url, description,
                            EPIC_API, collected_at,
                            "upcoming" if category == "即将免费" else "active",
                            start.astimezone(timezone.utc).isoformat(),
                            end.astimezone(timezone.utc).isoformat(), developer,
                            detail_text, price, icon_url,
                            collected_at, namespace, existing[0],
                        ),
                    )
                    updated += 1
                else:
                    await db.execute(
                        """INSERT INTO games
                           (platform, name, category, url, description,
                            source, status, region, source_type,
                            collected_at, package_id, chart_date,
                            promotion_status, promotion_start, promotion_end,
                            developer, detail_description, price,
                            currency, icon_url, detail_status,
                            detail_updated_at, epic_namespace)
                           VALUES
                           ('pc', ?, ?, ?, ?, ?, 'pending', 'us',
                            'epic', ?, ?, ?, ?, ?, ?, ?, ?, ?, 'USD', ?,
                            'success', ?, ?)""",
                        (
                            title, category, url, description,
                            EPIC_API, collected_at, epic_id,
                            chart_date,
                            "upcoming" if category == "即将免费" else "active",
                            start.astimezone(timezone.utc).isoformat(),
                            end.astimezone(timezone.utc).isoformat(),
                            developer, detail_text,
                            price, icon_url, collected_at, namespace,
                        ),
                    )
                    inserted += 1

            await db.execute(
                """UPDATE collection_runs
                   SET finished_at=?, found_count=?,
                       inserted_count=?, status='success'
                   WHERE id=?""",
                (now_utc(), found, inserted, run_id),
            )
            await db.commit()

        log.info(
            "Epic美国区采集完成 found=%s inserted=%s updated=%s",
            found, inserted, updated,
        )

    except Exception as exc:
        log.exception("Epic美国区采集失败")
        async with aiosqlite.connect(db_path, timeout=30) as db:
            await db.execute(
                """UPDATE collection_runs
                   SET finished_at=?, status='failed', error=?
                   WHERE id=?""",
                (now_utc(), str(exc)[:1000], run_id),
            )
            await db.commit()


async def epic_collect_loop(db_path):
    while True:
        try:
            log.info("开始 Epic 美国区免费游戏自动采集")
            await collect_epic_once(db_path)
        except Exception:
            log.exception("Epic采集任务异常")

        await asyncio.sleep(EPIC_INTERVAL)


async def collect_epic_chinese_once(db_path):
    async with aiosqlite.connect(db_path, timeout=30) as db:
        cursor = await db.execute(
            """SELECT id, package_id, epic_namespace,
                      name_zh, description_zh
               FROM games
               WHERE source_type='epic'
                 AND COALESCE(zh_status, 'pending') IN ('pending', 'partial')
                 AND (
                     zh_updated_at IS NULL
                  OR julianday(zh_updated_at) <
                     julianday('now', CASE
                         WHEN COALESCE(zh_status, 'pending')='partial'
                             THEN '-3 days'
                         ELSE '-1 day'
                     END)
                 )
               ORDER BY CASE WHEN status='approved' AND published_at IS NULL THEN 0 ELSE 1 END, id ASC
               LIMIT ?""",
            (EPIC_ZH_BATCH_SIZE,),
        )
        rows = await cursor.fetchall()

    if not rows:
        log.info("Epic中文补全：没有待处理商品")
        return 0

    elements = await asyncio.to_thread(fetch_epic_games_zh)

    # 必须同时匹配 Epic 商品 ID 和 namespace。
    zh_items = {}
    for item in elements:
        if not isinstance(item, dict):
            continue
        eid = str(item.get("id") or "").strip()
        namespace = str(item.get("namespace") or "").strip()
        if eid and namespace:
            zh_items[(eid, namespace)] = item

    completed = 0
    async with aiosqlite.connect(db_path, timeout=30) as db:
        for gid, package_id, namespace, old_name, old_desc in rows:
            key = (
                str(package_id or "").strip(),
                str(namespace or "").strip(),
            )
            item = zh_items.get(key)

            if not item:
                await db.execute(
                    """UPDATE games
                       SET zh_updated_at=datetime('now'),
                           zh_error=?
                       WHERE id=? AND source_type='epic'""",
                    ("中文接口未返回匹配的商品ID和namespace", gid),
                )
                continue

            old_name = str(old_name or "").strip()
            old_desc = str(old_desc or "").strip()
            candidate_name = str(item.get("title") or "").strip()
            candidate_desc = str(item.get("description") or "").strip()

            new_name = old_name or (
                candidate_name if contains_chinese(candidate_name) else ""
            )
            new_desc = old_desc or (
                candidate_desc if contains_chinese(candidate_desc) else ""
            )

            status = (
                "success" if new_name and new_desc
                else "partial" if new_name or new_desc
                else "pending"
            )

            if status != "success":
                error = "Epic中文接口未返回完整中文标题和介绍"
            else:
                error = None
                completed += 1

            await db.execute(
                """UPDATE games
                   SET name_zh=?,
                       description_zh=?,
                       zh_status=?,
                       zh_updated_at=datetime('now'),
                       zh_error=?
                   WHERE id=? AND source_type='epic'""",
                (new_name, new_desc, status, error, gid),
            )

        await db.commit()

    log.info(
        "Epic中文补全完成 batch=%s success=%s",
        len(rows), completed,
    )
    return completed


async def epic_zh_detail_loop(db_path):
    while True:
        try:
            log.info("开始 Epic 独立中文补全")
            await collect_epic_chinese_once(db_path)
        except Exception:
            log.exception("Epic中文补全任务异常")

        await asyncio.sleep(EPIC_ZH_INTERVAL)
