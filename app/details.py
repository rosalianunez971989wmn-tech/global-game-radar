import asyncio
import json
import logging
import re
import time
import urllib.parse
import urllib.request

import aiosqlite

log = logging.getLogger(__name__)

BATCH_SIZE = 10
DETAIL_INTERVAL = 30 * 60
REQUEST_DELAY = 2


def fetch_google_details(package, country="us"):
    from google_play_scraper import app as gp_app

    data = gp_app(
        package,
        lang="en",
        country=country
    )

    return {
        "developer": data.get("developer") or "",
        "detail_description": data.get("description") or "",
        "rating": data.get("score"),
        "rating_count": data.get("ratings"),
        "price": data.get("price"),
        "currency": data.get("currency"),
        "icon_url": data.get("icon") or "",
        "screenshots": json.dumps(
            data.get("screenshots") or [],
            ensure_ascii=False
        ),
        "installs": data.get("installs") or "",
        "content_rating": data.get("contentRating") or "",
    }


def fetch_apple_details(url, region):
    match = re.search(r"/id(\d+)", url or "")
    if not match:
        raise ValueError("无法从 App Store 链接提取 Apple ID")

    app_id = match.group(1)
    api_url = (
        "https://itunes.apple.com/lookup?"
        + urllib.parse.urlencode({
            "id": app_id,
            "country": region,
        })
    )

    request = urllib.request.Request(
        api_url,
        headers={"User-Agent": "GlobalGameRadar/1.0"}
    )

    with urllib.request.urlopen(request, timeout=30) as response:
        data = json.loads(response.read().decode("utf-8"))

    results = data.get("results") or []
    if not results:
        raise RuntimeError("Apple Lookup没有返回应用详情")

    item = results[0]

    return {
        "developer": item.get("artistName") or "",
        "detail_description": item.get("description") or "",
        "rating": item.get("averageUserRating"),
        "rating_count": item.get("userRatingCount"),
        "price": item.get("price"),
        "currency": item.get("currency"),
        "icon_url": item.get("artworkUrl512") or item.get("artworkUrl100") or "",
        "screenshots": json.dumps(
            item.get("screenshotUrls") or [],
            ensure_ascii=False
        ),
        "installs": "",
        "content_rating": item.get("contentAdvisoryRating") or "",
    }


def fetch_google_chinese_details(package):
    from google_play_scraper import app as gp_app

    data = gp_app(package, lang="zh_CN", country="cn")
    return {
        "name_zh": str(data.get("title") or "").strip(),
        "description_zh": str(data.get("description") or "").strip(),
    }


def fetch_apple_chinese_details(url):
    match = re.search(r"/id(\d+)", url or "")
    if not match:
        raise ValueError("无法提取 App Store Apple ID")

    api_url = (
        "https://itunes.apple.com/lookup?"
        + urllib.parse.urlencode({
            "id": match.group(1),
            "country": "cn",
        })
    )

    request = urllib.request.Request(
        api_url,
        headers={"User-Agent": "GlobalGameRadar/1.0"}
    )

    with urllib.request.urlopen(request, timeout=30) as response:
        data = json.loads(response.read().decode("utf-8"))

    results = data.get("results") or []
    if not results:
        raise RuntimeError("Apple中国区Lookup没有返回应用详情")

    item = results[0]
    return {
        "name_zh": str(item.get("trackName") or "").strip(),
        "description_zh": str(item.get("description") or "").strip(),
    }


async def collect_details_once(db_path):
    async with aiosqlite.connect(db_path, timeout=30) as db:
        cursor = await db.execute("""
            WITH candidates AS (
                SELECT
                    id, platform, region, url, package_id,
                    ROW_NUMBER() OVER (
                        PARTITION BY platform
                        ORDER BY
                            CASE WHEN detail_status='failed' THEN 0 ELSE 1 END,
                            id ASC
                    ) AS platform_rank,
                    CASE WHEN platform='android' THEN 0 ELSE 1 END AS platform_order
                FROM games
                WHERE platform IN ('android', 'ios')
                  AND (
                      detail_status IS NULL
                      OR detail_status IN ('pending', 'failed')
                      OR detail_updated_at IS NULL
                      OR julianday(detail_updated_at) < julianday('now', '-30 days')
                  )
            )
            SELECT id, platform, region, url, package_id
            FROM candidates
            ORDER BY platform_rank ASC, platform_order ASC
            LIMIT ?
        """, (BATCH_SIZE,))
        rows = await cursor.fetchall()

    if not rows:
        log.info("详情补全：没有待处理游戏")
        return 0

    completed = 0

    for gid, platform, region, url, package_id in rows:
        try:
            if platform == "android":
                if not package_id:
                    match = re.search(r"[?&]id=([^&]+)", url or "")
                    if not match:
                        raise ValueError("Google Play链接没有package ID")
                    package_id = urllib.parse.unquote(match.group(1))

                details = await asyncio.to_thread(
                    fetch_google_details,
                    package_id,
                    region if region in ("us", "cn") else "us"
                )
            else:
                details = await asyncio.to_thread(
                    fetch_apple_details,
                    url,
                    region if region in ("us", "cn") else "us"
                )

            async with aiosqlite.connect(db_path, timeout=30) as db:
                await db.execute("""
                    UPDATE games
                    SET package_id=COALESCE(NULLIF(package_id, ''), ?),
                        developer=?,
                        detail_description=?,
                        rating=?,
                        rating_count=?,
                        price=?,
                        currency=?,
                        icon_url=?,
                        screenshots=?,
                        installs=?,
                        content_rating=?,
                        detail_updated_at=datetime('now'),
                        detail_status='success',
                        detail_error=NULL
                    WHERE id=?
                """, (
                    package_id,
                    details["developer"],
                    details["detail_description"],
                    details["rating"],
                    details["rating_count"],
                    details["price"],
                    details["currency"],
                    details["icon_url"],
                    details["screenshots"],
                    details["installs"],
                    details["content_rating"],
                    gid
                ))
                await db.commit()

            completed += 1
            log.info("游戏详情补全成功 game_id=%s platform=%s", gid, platform)

        except Exception as exc:
            log.warning("游戏详情补全失败 game_id=%s error=%s", gid, exc)

            async with aiosqlite.connect(db_path, timeout=30) as db:
                await db.execute("""
                    UPDATE games
                    SET detail_status='failed',
                        detail_error=?
                    WHERE id=?
                """, (str(exc)[:1000], gid))
                await db.commit()

        await asyncio.sleep(REQUEST_DELAY)

    log.info("详情补全批次结束 total=%s success=%s",
             len(rows), completed)
    return completed


ZH_BATCH_SIZE = 10
ZH_INTERVAL = 3 * 60 * 60
ZH_REQUEST_DELAY = 2


def _contains_chinese(value):
    return bool(re.search(r"[\u3400-\u4dbf\u4e00-\u9fff]", str(value or "")))


async def collect_chinese_details_once(db_path):
    async with aiosqlite.connect(db_path, timeout=30) as db:
        cursor = await db.execute("""
            SELECT id, platform, url, package_id, name_zh, description_zh
            FROM games
            WHERE platform IN ('android', 'ios')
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
            LIMIT ?
        """, (ZH_BATCH_SIZE,))
        rows = await cursor.fetchall()

    if not rows:
        log.info("中文补全：没有待处理游戏")
        return 0

    completed = 0

    for gid, platform, url, package_id, old_name, old_desc in rows:
        try:
            if platform == "android":
                if not package_id:
                    match = re.search(r"[?&]id=([^&]+)", url or "")
                    if not match:
                        raise ValueError("Google Play链接没有package ID")
                    package_id = urllib.parse.unquote(match.group(1))

                result = await asyncio.to_thread(
                    fetch_google_chinese_details, package_id
                )
            else:
                result = await asyncio.to_thread(
                    fetch_apple_chinese_details, url
                )

            old_name = str(old_name or "").strip()
            old_desc = str(old_desc or "").strip()
            candidate_name = str(result.get("name_zh") or "").strip()
            candidate_desc = str(result.get("description_zh") or "").strip()

            new_name = old_name or (
                candidate_name if _contains_chinese(candidate_name) else ""
            )
            new_desc = old_desc or (
                candidate_desc if _contains_chinese(candidate_desc) else ""
            )

            status = (
                "success" if new_name and new_desc
                else "partial" if new_name or new_desc
                else "pending"
            )

            error = None if status == "success" else (
                "中国区接口未返回完整中文数据"
            )

            async with aiosqlite.connect(db_path, timeout=30) as db:
                await db.execute("""
                    UPDATE games
                    SET name_zh=?,
                        description_zh=?,
                        zh_status=?,
                        zh_updated_at=datetime('now'),
                        zh_error=?
                    WHERE id=?
                """, (new_name, new_desc, status, error, gid))
                await db.commit()

            if status == "success":
                completed += 1

            log.info(
                "中文补全结束 game_id=%s platform=%s status=%s",
                gid, platform, status
            )

        except Exception as exc:
            log.warning(
                "中文补全失败 game_id=%s error=%s", gid, exc
            )
            async with aiosqlite.connect(db_path, timeout=30) as db:
                await db.execute("""
                    UPDATE games
                    SET zh_updated_at=datetime('now'),
                        zh_error=?
                    WHERE id=?
                """, (str(exc)[:1000], gid))
                await db.commit()

        await asyncio.sleep(ZH_REQUEST_DELAY)

    log.info(
        "中文补全批次结束 total=%s success=%s",
        len(rows), completed
    )
    return completed


async def zh_detail_collect_loop(db_path):
    while True:
        try:
            await collect_chinese_details_once(db_path)
        except Exception:
            log.exception("独立中文补全任务异常")

        await asyncio.sleep(ZH_INTERVAL)


async def detail_collect_loop(db_path):
    while True:
        try:
            await collect_details_once(db_path)
        except Exception:
            log.exception("详情补全任务异常")

        await asyncio.sleep(DETAIL_INTERVAL)
