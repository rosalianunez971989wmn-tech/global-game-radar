import asyncio
import json
import logging
import re
import urllib.request
import urllib.parse
from datetime import datetime, timezone

import aiosqlite

from opencc import OpenCC
_OPENCC_T2S = OpenCC('t2s')

log = logging.getLogger(__name__)


def contains_chinese(value):
    return bool(
        re.search(r"[\u3400-\u4dbf\u4e00-\u9fff]",
                  str(value or ""))
    )


BASE_URL = (
    "https://raw.githubusercontent.com/"
    "Ephellon/game-store-catalog/main/epic/"
)
DAILY_INTERVAL = 24 * 60 * 60
RETRY_INTERVAL = 60 * 60
BATCH_SIZE = 100

CATALOG_ZH_INTERVAL = 3 * 60 * 60
CATALOG_ZH_BATCH_SIZE = 20
CATALOG_ZH_REQUEST_DELAY = 2
CATALOG_ZH_API = (
    "https://store-content.ak.epicgames.com/api/zh-CN/content/products/"
)


def now_utc():
    return datetime.now(timezone.utc).isoformat()


def fetch_json(filename):
    req = urllib.request.Request(
        BASE_URL + filename,
        headers={"User-Agent": "GlobalGameRadar/1.0"},
    )
    with urllib.request.urlopen(req, timeout=120) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_catalog():
    metadata = fetch_json("%24.json")
    data = fetch_json("%21.json")

    if not isinstance(metadata, dict):
        raise RuntimeError("Epic目录元数据格式异常")

    if not isinstance(data, list) or len(data) < 1000:
        raise RuntimeError("Epic目录数据异常或不完整")

    games = []
    seen = set()

    for row in data:
        if not isinstance(row, (list, tuple)) or len(row) < 2:
            continue

        name, item = row[0], row[1]
        if not isinstance(item, dict) or item.get("type") != "game":
            continue

        name = str(name or item.get("name") or "").strip()
        uid = str(item.get("uuid") or "").strip()

        if not name or not uid or uid in seen:
            continue

        seen.add(uid)
        games.append((name, item))

    if len(games) < 1000:
        raise RuntimeError("Epic完整游戏数量异常，停止同步")

    return metadata, games


async def collect_epic_catalog_once(db_path):
    run_id = None

    async with aiosqlite.connect(db_path, timeout=30) as db:
        cursor = await db.execute(
            """INSERT INTO collection_runs
               (source, region, started_at, status)
               VALUES (?, ?, ?, ?)""",
            ("epic_catalog", "us", now_utc(), "running"),
        )
        run_id = cursor.lastrowid
        await db.commit()

    try:
        metadata, games = await asyncio.to_thread(fetch_catalog)

        inserted = 0
        updated = 0
        skipped = 0

        async with aiosqlite.connect(db_path, timeout=30) as db:
            cursor = await db.execute(
                """SELECT package_id, id FROM games
                   WHERE source_type='epic_catalog'
                     AND package_id IS NOT NULL"""
            )
            catalog_ids = {
                str(uid): int(gid)
                for uid, gid in await cursor.fetchall()
            }

            cursor = await db.execute(
                """SELECT package_id FROM games
                   WHERE source_type!='epic_catalog'
                     AND package_id IS NOT NULL"""
            )
            other_ids = {
                str(row[0]) for row in await cursor.fetchall()
            }

            cursor = await db.execute(
                """SELECT lower(trim(name)) FROM games
                   WHERE source_type!='epic_catalog'
                     AND name IS NOT NULL"""
            )
            other_names = {
                str(row[0]) for row in await cursor.fetchall()
            }

            operations = []

            for name, item in games:
                uid = str(item["uuid"])

                href = str(item.get("href") or "")
                if not href.startswith(("https://", "http://")):
                    href = (
                        "https://store.epicgames.com/en-US/browse?q="
                        + urllib.parse.quote(name)
                    )

                platforms = item.get("platforms") or []
                platform_text = ", ".join(str(x) for x in platforms)
                price_text = str(item.get("price") or "未知")

                description = (
                    "Epic公开游戏目录"
                    f"｜平台：{platform_text or '未注明'}"
                    f"｜目录参考价：{price_text}（非实时价格）"
                )

                image_url = str(item.get("image") or "")
                if not image_url.startswith(("https://", "http://")):
                    image_url = None

                collected_at = now_utc()

                if uid in catalog_ids:
                    operations.append((
                        "update",
                        (
                            name, "Epic游戏目录", href, description,
                            "Epic公开游戏目录", image_url, collected_at,
                            catalog_ids[uid],
                        ),
                    ))
                    continue

                if uid in other_ids or name.casefold() in other_names:
                    skipped += 1
                    continue

                operations.append((
                    "insert",
                    (
                        "pc", name, "Epic游戏目录", href, description,
                        "Epic公开游戏目录", "pending", "us",
                        "epic_catalog", collected_at, uid, image_url,
                        "pending",
                    ),
                ))

                other_ids.add(uid)
                other_names.add(name.casefold())

            for offset in range(0, len(operations), BATCH_SIZE):
                batch = operations[offset:offset + BATCH_SIZE]

                for operation, values in batch:
                    if operation == "update":
                        await db.execute(
                            """UPDATE games
                               SET name=?, category=?, url=?,
                                   description=?, source=?, icon_url=?,
                                   collected_at=?
                               WHERE id=? AND source_type='epic_catalog'""",
                            values,
                        )
                        updated += 1
                    else:
                        await db.execute(
                            """INSERT INTO games
                               (platform, name, category, url, description,
                                source, status, region, source_type,
                                collected_at, package_id, icon_url,
                                detail_status)
                               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                            values,
                        )
                        inserted += 1

                await db.execute(
                    """UPDATE collection_runs
                       SET found_count=?, inserted_count=?
                       WHERE id=?""",
                    (len(games), inserted, run_id),
                )
                await db.commit()

            await db.execute(
                """UPDATE collection_runs
                   SET finished_at=?, found_count=?,
                       inserted_count=?, status='success', error=NULL
                   WHERE id=?""",
                (now_utc(), len(games), inserted, run_id),
            )
            await db.commit()

        log.info(
            "Epic目录同步完成 date=%s found=%s inserted=%s updated=%s skipped=%s",
            metadata.get("date"), len(games), inserted, updated, skipped,
        )

    except Exception as exc:
        log.exception("Epic目录同步失败")
        async with aiosqlite.connect(db_path, timeout=30) as db:
            await db.execute(
                """UPDATE collection_runs
                   SET finished_at=?, status='failed', error=?
                   WHERE id=?""",
                (now_utc(), str(exc)[:1000], run_id),
            )
            await db.commit()
        raise




def fetch_epic_catalog_product_zh(slug):
    """获取单个Epic目录商品的简体中文详情页数据。"""
    url = CATALOG_ZH_API + urllib.parse.quote(slug, safe="")
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "GlobalGameRadar/1.0"},
    )

    with urllib.request.urlopen(req, timeout=35) as response:
        payload = json.loads(response.read().decode("utf-8"))

    pages = payload.get("pages") if isinstance(payload, dict) else None
    if not isinstance(pages, list):
        raise RuntimeError("Epic商品详情接口返回格式异常")

    return pages


def parse_epic_catalog_zh_page(pages, package_id):
    """严格匹配主商品ID，不把DLC或版本页误写入目录记录。"""
    package_id = str(package_id or "").strip()
    if not package_id:
        return None

    matches = []

    for page in pages:
        if not isinstance(page, dict):
            continue

        if page.get("type") != "productHome":
            continue

        offer = page.get("offer") or {}
        offer_id = str(offer.get("id") or "").strip()

        if offer_id == package_id:
            matches.append(page)

    # 多个主商品页匹配同一ID时不猜测。
    if len(matches) != 1:
        return None

    page = matches[0]
    data = page.get("data") or {}
    about = data.get("about") or {}
    seo = data.get("seo") or {}
    offer = page.get("offer") or {}

    def first_chinese(values):
        for value in values:
            value = str(value or "").strip()
            if contains_chinese(value):
                return _OPENCC_T2S.convert(value)
        return ""

    name_zh = first_chinese((
        page.get("productName"),
        page.get("navTitle"),
        data.get("navTitle"),
        about.get("title"),
        seo.get("title"),
    ))

    description_zh = first_chinese((
        about.get("description"),
        about.get("shortDescription"),
    ))

    return {
        "name_zh": name_zh,
        "description_zh": description_zh,
        "namespace": str(offer.get("namespace") or "").strip(),
    }


async def collect_epic_catalog_chinese_once(db_path):
    """独立补全Epic公开目录中文字段，不影响其他来源。"""
    async with aiosqlite.connect(db_path, timeout=30) as db:
        cursor = await db.execute(
            """SELECT id, name, url, package_id,
                      name_zh, description_zh
               FROM games
               WHERE source_type='epic_catalog'
                 AND COALESCE(zh_status, 'pending') IN ('pending', 'partial')
                 AND url LIKE '%/p/%'
                 AND (
                     zh_updated_at IS NULL
                  OR julianday(zh_updated_at) <
                     julianday('now', CASE
                         WHEN zh_error LIKE 'HTTP Error 404:%'
                             THEN '-7 days'
                         WHEN COALESCE(zh_status, 'pending')='partial'
                             THEN '-3 days'
                         ELSE '-1 day'
                     END)
                 )
               ORDER BY
                 CASE WHEN status='approved' AND published_at IS NULL
                      THEN 0 ELSE 1 END,
                 CASE WHEN zh_updated_at IS NULL THEN 0 ELSE 1 END,
                 COALESCE(julianday(zh_updated_at), 0) ASC,
                 id ASC
               LIMIT ?""",
            (CATALOG_ZH_BATCH_SIZE,),
        )
        rows = await cursor.fetchall()

    if not rows:
        log.info("Epic目录中文补全：没有待处理记录")
        return 0

    # 先按slug分组。同一批中重复slug只请求一次。
    groups = {}

    for row in rows:
        gid, name, url, package_id, old_name, old_desc = row

        path = urllib.parse.urlparse(url or "").path.rstrip("/")
        parts = path.split("/")

        if len(parts) < 2 or parts[-2].lower() != "p":
            groups.setdefault(None, []).append(row)
            continue

        slug = parts[-1].strip()
        if not slug:
            groups.setdefault(None, []).append(row)
            continue

        groups.setdefault(slug, []).append(row)

    completed = 0
    processed_ids = set()

    async with aiosqlite.connect(db_path, timeout=30) as db:
        for slug, grouped_rows in groups.items():
            if slug is None:
                for row in grouped_rows:
                    await db.execute(
                        """UPDATE games
                           SET zh_updated_at=datetime('now'),
                               zh_error=?
                           WHERE id=? AND source_type='epic_catalog'""",
                        ("Epic商品详情链接无法提取slug", row[0]),
                    )
                    processed_ids.add(row[0])
                await db.commit()
                continue

            try:
                pages = await asyncio.to_thread(
                    fetch_epic_catalog_product_zh, slug
                )

                for row in grouped_rows:
                    gid, name, url, package_id, old_name, old_desc = row

                    item = parse_epic_catalog_zh_page(
                        pages, package_id
                    )

                    if item is None:
                        await db.execute(
                            """UPDATE games
                               SET zh_updated_at=datetime('now'),
                                   zh_error=?
                               WHERE id=? AND source_type='epic_catalog'""",
                            (
                                "详情页没有找到唯一匹配的主商品ID",
                                gid,
                            ),
                        )
                        processed_ids.add(gid)
                        continue

                    old_name = str(old_name or "").strip()
                    old_desc = str(old_desc or "").strip()

                    new_name = old_name or item["name_zh"]
                    new_desc = old_desc or item["description_zh"]

                    status = (
                        "success" if new_name and new_desc
                        else "partial" if new_name or new_desc
                        else "pending"
                    )

                    error = (
                        None if status == "success"
                        else "Epic详情页未返回完整中文名称和介绍"
                    )

                    await db.execute(
                        """UPDATE games
                           SET name_zh=?,
                               description_zh=?,
                               epic_namespace=CASE
                                   WHEN ? != '' THEN ?
                                   ELSE epic_namespace
                               END,
                               zh_status=?,
                               zh_updated_at=datetime('now'),
                               zh_error=?
                           WHERE id=? AND source_type='epic_catalog'""",
                        (
                            new_name,
                            new_desc,
                            item["namespace"],
                            item["namespace"],
                            status,
                            error,
                            gid,
                        ),
                    )
                    processed_ids.add(gid)

                    if status == "success":
                        completed += 1

            except Exception as exc:
                log.warning(
                    "Epic目录中文详情失败 slug=%s error=%s",
                    slug, str(exc)[:500],
                )

                for row in grouped_rows:
                    await db.execute(
                        """UPDATE games
                           SET zh_updated_at=datetime('now'),
                               zh_error=?
                           WHERE id=? AND source_type='epic_catalog'""",
                        (str(exc)[:1000], row[0]),
                    )
                    processed_ids.add(row[0])

            await db.commit()
            await asyncio.sleep(CATALOG_ZH_REQUEST_DELAY)

        await db.commit()

    log.info(
        "Epic目录中文补全完成 selected=%s processed=%s success=%s",
        len(rows), len(processed_ids), completed,
    )
    return completed


async def epic_catalog_zh_detail_loop(db_path):
    while True:
        try:
            log.info("开始Epic完整目录独立中文补全")
            await collect_epic_catalog_chinese_once(db_path)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Epic目录中文补全任务异常")

        await asyncio.sleep(CATALOG_ZH_INTERVAL)


async def epic_catalog_collect_loop(db_path):
    while True:
        success = False
        try:
            log.info("开始 Epic 完整游戏目录自动同步")
            await collect_epic_catalog_once(db_path)
            success = True
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Epic目录自动同步异常")

        await asyncio.sleep(
            DAILY_INTERVAL if success else RETRY_INTERVAL
        )
