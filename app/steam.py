
import asyncio
import html
import json
import logging
import re
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone

import aiosqlite

log = logging.getLogger(__name__)

STEAM_INTERVAL = 6 * 60 * 60
STEAM_REGIONS = {
    "cn": "schinese",
    "us": "english",
    "jp": "japanese",
    "kr": "koreana",
    "gb": "english",
}

STEAM_API = "https://store.steampowered.com/api/featuredcategories/"

STEAM_DETAILS_API = (
    "https://store.steampowered.com/api/appdetails/"
)

STEAM_CATEGORIES = {
    "top_sellers": "Steam畅销榜",
    "new_releases": "Steam新发行",
    "specials": "Steam促销",
    "coming_soon": "Steam即将推出",
}


def now_utc():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def contains_chinese(value):
    """判断文本是否包含简体中文常用汉字。"""
    text = str(value or "")
    return bool(re.search(r"[\u3400-\u4dbf\u4e00-\u9fff]", text))


def _get_json(url, timeout=35):
    request = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 GlobalGameRadar/1.0"
        },
    )

    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


STEAM_DETAILS_MIN_INTERVAL = 2.0
_steam_details_next_request_at = 0.0
_steam_details_cooldown_until = 0.0


def fetch_steam_app_details(appid, region='us', language='english'):
    url = (
        f"{STEAM_DETAILS_API}?appids={appid}"
        f"&cc={region}&l={language}"
    )

    global _steam_details_next_request_at, _steam_details_cooldown_until

    now = time.monotonic()
    wait_until = max(
        _steam_details_next_request_at,
        _steam_details_cooldown_until,
    )
    if wait_until > now:
        time.sleep(wait_until - now)

    _steam_details_next_request_at = (
        time.monotonic() + STEAM_DETAILS_MIN_INTERVAL
    )

    try:
        payload = _get_json(url, timeout=25)
    except urllib.error.HTTPError as exc:
        if exc.code == 429:
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            try:
                delay = min(max(float(retry_after), 1.0), 300.0)
            except (TypeError, ValueError):
                delay = 60.0

            _steam_details_cooldown_until = (
                time.monotonic() + delay
            )
            log.warning(
                "Steam详情接口触发429，暂停详情请求 %.0f 秒",
                delay,
            )
        else:
            log.warning(
                "Steam详情HTTP错误 appid=%s region=%s status=%s reason=%s",
                appid, region, exc.code, str(exc.reason)[:200],
            )
        raise
    except urllib.error.URLError as exc:
        log.warning(
            "Steam详情网络错误 appid=%s region=%s reason=%s",
            appid, region, str(exc.reason)[:200],
        )
        raise
    except (TimeoutError, json.JSONDecodeError) as exc:
        log.warning(
            "Steam详情请求或JSON解析错误 appid=%s region=%s type=%s error=%s",
            appid, region, type(exc).__name__, str(exc)[:200],
        )
        raise

    if not isinstance(payload, dict):
        raise RuntimeError(f"Steam详情格式错误：{appid}")

    entry = payload.get(str(appid))

    if not isinstance(entry, dict):
        raise RuntimeError(f"Steam详情响应缺少有效条目：{appid}")

    if entry.get("success") is not True:
        log.warning(
            "Steam详情success=false appid=%s region=%s language=%s error=%s",
            appid, region, language, str(entry.get("error") or "unknown")[:200],
        )
        raise RuntimeError(f"Steam详情暂不可用：{appid}")

    data = entry.get("data")

    if not isinstance(data, dict):
        raise RuntimeError(f"Steam详情缺少data：{appid}")

    app_type = data.get("type")

    # 只有官方明确确认的游戏才允许进入采集结果。
    if app_type != "game":
        return False

    descriptors = data.get("content_descriptors") or {}

    if not isinstance(descriptors, dict):
        descriptors = {}

    descriptor_ids = descriptors.get("ids") or []
    if not isinstance(descriptor_ids, list):
        descriptor_ids = []

    notes = str(descriptors.get("notes") or "").strip()

    detail_parts = []

    if descriptor_ids:
        detail_parts.append(
            "Steam内容描述符ID：" +
            ", ".join(str(x) for x in descriptor_ids)
        )

    if notes:
        detail_parts.append("Steam内容说明：" + notes)

    detail_description = "\n\n".join(detail_parts) or None

    required_age = data.get("required_age")
    if required_age is not None:
        required_age = str(required_age)

    store_categories = []
    for field in ("categories", "genres"):
        values = data.get(field) or []
        if isinstance(values, list):
            for value in values:
                if isinstance(value, dict):
                    label = str(value.get("description") or "").strip()
                    if label and label not in store_categories:
                        store_categories.append(label)

    age_value = str(required_age or "0").strip()
    if descriptor_ids or notes or (age_value.isdigit() and int(age_value) > 0):
        warning = "需管理员人工核查Steam内容描述符及年龄信息"
        detail_description = (
            f"{detail_description}\n\n{warning}"
            if detail_description else warning
        )

    developers = data.get("developers") or []
    if not isinstance(developers, list):
        developers = []

    developer = ", ".join(
        str(value).strip()
        for value in developers
        if isinstance(value, str) and value.strip()
    ) or None

    raw_game_description = (
        data.get("short_description")
        or data.get("about_the_game")
        or data.get("detailed_description")
        or ""
    )
    game_description = html.unescape(
        re.sub(r"<[^>]*>", " ", str(raw_game_description))
    )
    game_description = re.sub(r"\s+", " ", game_description).strip()

    return {
        "name": str(data.get("name") or "").strip(),
        "developer": developer,
        "game_description": game_description or None,
        "detail_description": detail_description,
        "content_rating": required_age,
        "store_categories": store_categories,
        "header_image": data.get("header_image"),
        "screenshots": [
            item.get("path_full")
            for item in (data.get("screenshots") or [])
            if isinstance(item, dict) and item.get("path_full")
        ],
    }


def fetch_steam_category(
    category,
    detail_cache=None,
    region='us',
    language='english',
    payload=None,
):
    if category not in STEAM_CATEGORIES:
        raise ValueError(f"未知Steam榜单：{category}")

    if detail_cache is None:
        detail_cache = {}

    if payload is None:
        payload = _get_json(f'{STEAM_API}?cc={region}&l={language}')

    if not isinstance(payload, dict):
        raise RuntimeError("Steam接口返回格式错误")

    section = payload.get(category)

    if not isinstance(section, dict):
        raise RuntimeError(f"Steam榜单不存在：{category}")

    items = section.get("items")

    if not isinstance(items, list):
        raise RuntimeError(f"Steam榜单数据格式错误：{category}")

    games = []
    seen_appids = set()

    for original_rank, item in enumerate(items, start=1):
        if not isinstance(item, dict):
            continue

        raw_id = item.get("id")

        if not str(raw_id or "").isdigit():
            continue

        appid = str(raw_id)

        if appid in seen_appids:
            continue

        seen_appids.add(appid)

        name = str(item.get("name") or "").strip()

        if not name:
            continue

        # 共享缓存：同一个App ID在不同榜单只请求一次详情。
        cache_key = (region, appid)
        if cache_key not in detail_cache:
            try:
                detail_cache[cache_key] = fetch_steam_app_details(appid, region, language)
                time.sleep(0.15)
            except Exception as exc:
                # 本轮暂存失败，避免其他榜单重复请求；下一轮重新尝试。
                detail_cache[cache_key] = None
                log.warning(
                    "Steam详情请求失败 appid=%s error=%s",
                    appid,
                    str(exc)[:300],
                )
                continue

        details = detail_cache[cache_key]

        # False表示官方详情已确认不是游戏。
        if details is False:
            continue

        if not isinstance(details, dict):
            continue

        verified_name = details.get("name") or name

        final_price = item.get("final_price")
        currency = item.get("currency")

        price = None

        if (
            isinstance(final_price, (int, float))
            and not isinstance(final_price, bool)
            and isinstance(currency, str)
            and currency.strip()
        ):
            price = round(float(final_price) / 100, 2)
            currency = currency.strip()
        else:
            currency = None

        discount = item.get("discount_percent")

        if not isinstance(discount, (int, float)):
            discount = None

        games.append({
            "appid": appid,
            "name": verified_name,
            "developer": details.get("developer"),
            "url": f"https://store.steampowered.com/app/{appid}/",
            "price": price,
            "currency": currency,
            "discount": discount,
            "rank": original_rank,
            "game_description": details.get("game_description"),
            "detail_description": details.get("detail_description"),
            "content_rating": details.get("content_rating"),
            "store_categories": details.get("store_categories", []),
            "header_image": details.get("header_image"),
            "screenshots": details.get("screenshots", []),
        })

    min_valid_games = 2 if category == "top_sellers" else 3

    if len(games) < min_valid_games:
        raise RuntimeError(
            f"Steam榜单有效游戏数量异常："
            f"{category}，数量={len(games)}，"
            f"最低要求={min_valid_games}"
        )

    return games


async def collect_steam_once(db_path):
    # 四个榜单共用缓存，避免重复请求同一App详情。
    detail_cache = {}

    async with aiosqlite.connect(db_path, timeout=30) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS steam_region_details (
                appid TEXT NOT NULL,
                region TEXT NOT NULL,
                language TEXT,
                game_id INTEGER NOT NULL,
                name TEXT,
                developer TEXT,
                detail_description TEXT,
                game_description TEXT,
                content_rating TEXT,
                price REAL,
                currency TEXT,
                discount REAL,
                store_categories TEXT,
                header_image TEXT,
                screenshots TEXT,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (appid, region)
            )
        """)
        columns = {
            row[1] for row in
            await (await db.execute(
                "PRAGMA table_info(steam_region_details)"
            )).fetchall()
        }
        if "header_image" not in columns:
            await db.execute(
                "ALTER TABLE steam_region_details ADD COLUMN header_image TEXT"
            )
        if "screenshots" not in columns:
            await db.execute(
                "ALTER TABLE steam_region_details ADD COLUMN screenshots TEXT"
            )
        if "game_description" not in columns:
            await db.execute(
                "ALTER TABLE steam_region_details ADD COLUMN game_description TEXT"
            )

        await db.execute("""
            CREATE INDEX IF NOT EXISTS idx_steam_region_game
            ON steam_region_details(game_id, region)
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS steam_chart_entries (
                game_id INTEGER NOT NULL,
                appid TEXT NOT NULL,
                region TEXT NOT NULL,
                chart_key TEXT NOT NULL,
                chart_name TEXT NOT NULL,
                chart_date TEXT NOT NULL,
                rank INTEGER NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (game_id, chart_key, region, chart_date)
            )
        """)
        await db.execute("""
            CREATE INDEX IF NOT EXISTS idx_steam_chart_lookup
            ON steam_chart_entries(chart_key, region, chart_date, rank)
        """)
        await db.commit()

    for region, language in STEAM_REGIONS.items():
        detail_cache = {}
        region_payload = None
        region_payload_error = None
        for category, category_name in STEAM_CATEGORIES.items():
            source_name = f"steam_{region}_{category}"
            started = now_utc()

            async with aiosqlite.connect(db_path, timeout=30) as db:
                cursor = await db.execute(
                    """INSERT INTO collection_runs
                       (source, region, started_at, status)
                       VALUES (?, ?, ?, 'running')""",
                    (source_name, region, started),
                )
                run_id = cursor.lastrowid
                await db.commit()

            try:
                if region_payload is None and region_payload_error is None:
                    try:
                        region_payload = await asyncio.to_thread(
                            _get_json,
                            f'{STEAM_API}?cc={region}&l={language}',
                        )
                        if not isinstance(region_payload, dict):
                            raise RuntimeError("Steam地区榜单响应不是JSON对象")
                    except Exception as exc:
                        region_payload_error = exc

                if region_payload_error is not None:
                    raise RuntimeError(
                        f"Steam地区榜单接口请求失败：{region}："
                        f"{region_payload_error}"
                    )

                games = await asyncio.to_thread(
                    fetch_steam_category,
                    category,
                    detail_cache,
                    region,
                    language,
                    region_payload,
                )

                inserted = 0
                updated = 0
                chart_date = datetime.now(timezone.utc).date().isoformat()

                async with aiosqlite.connect(db_path, timeout=30) as db:
                    for game in games:
                        appid = game["appid"]
                        rank = game["rank"]

                        description = f"Steam{region.upper()}区{category_name}"

                        discount = game.get("discount")
                        if (
                            isinstance(discount, (int, float))
                            and discount > 0
                        ):
                            description += f"；折扣：{int(discount)}%"

                        collected_at = now_utc()

                        cursor = await db.execute(
                            """SELECT id FROM games
                               WHERE platform='pc'
                                 AND source_type='steam'
                                 AND package_id=?
                               LIMIT 1""",
                            (appid,),
                        )
                        existing = await cursor.fetchone()

                        if existing:
                            game_id = existing[0]
                            await db.execute(
                                """UPDATE games
                                   SET platform='pc',
                                       url=?,
                                       collected_at=?,
                                       package_id=?,
                                       source=CASE
                                           WHEN source_type='steam' THEN ?
                                           ELSE source
                                       END
                                   WHERE id=?""",
                                (
                                    game["url"],
                                    collected_at,
                                    appid,
                                    STEAM_API,
                                    game_id,
                                ),
                            )
                            updated += 1
                        else:
                            cursor = await db.execute(
                                """INSERT INTO games
                                   (platform, name, url, source, status,
                                    source_type, collected_at, package_id)
                                   VALUES ('pc', ?, ?, ?, 'pending',
                                           'steam', ?, ?)""",
                                (
                                    f"Steam App {appid}",
                                    game["url"],
                                    STEAM_API,
                                    collected_at,
                                    appid,
                                ),
                            )
                            game_id = cursor.lastrowid
                            inserted += 1

                        if region == "cn":
                            cursor = await db.execute(
                                """SELECT name_zh, description_zh,
                                          zh_status, zh_error
                                   FROM games WHERE id=?""",
                                (game_id,),
                            )
                            old = await cursor.fetchone()

                            if old is None:
                                raise RuntimeError(
                                    f"Steam中文字段关联失败：{appid}"
                                )

                            old_name = str(old[0] or "").strip()
                            old_desc = str(old[1] or "").strip()

                            candidate_name = str(game.get("name") or "").strip()
                            candidate_desc = str(
                                game.get("game_description") or ""
                            ).strip()

                            new_name = old_name or (
                                candidate_name
                                if contains_chinese(candidate_name) else ""
                            )
                            new_desc = old_desc or (
                                candidate_desc
                                if contains_chinese(candidate_desc) else ""
                            )

                            zh_status = (
                                "success" if new_name and new_desc
                                else "partial" if new_name or new_desc
                                else "pending"
                            )

                            if (
                                new_name != str(old[0] or "")
                                or new_desc != str(old[1] or "")
                                or old[2] != zh_status
                            ):
                                await db.execute(
                                    """UPDATE games
                                       SET name_zh=?,
                                           description_zh=?,
                                           zh_status=?,
                                           zh_updated_at=?,
                                           zh_error=NULL
                                       WHERE id=?""",
                                    (
                                        new_name,
                                        new_desc,
                                        zh_status,
                                        collected_at,
                                        game_id,
                                    ),
                                )

                        await db.execute(
                            """INSERT INTO steam_region_details
                               (appid, region, language, game_id, name,
                                developer, detail_description, game_description,
                                content_rating, price, currency, discount,
                                store_categories, header_image, screenshots, updated_at)
                               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                               ON CONFLICT(appid, region) DO UPDATE SET
                                   language=excluded.language,
                                   game_id=excluded.game_id,
                                   name=excluded.name,
                                   developer=excluded.developer,
                                   detail_description=excluded.detail_description,
                                   game_description=excluded.game_description,
                                   content_rating=excluded.content_rating,
                                   price=excluded.price,
                                   currency=excluded.currency,
                                   discount=excluded.discount,
                                   store_categories=excluded.store_categories,
                                   header_image=excluded.header_image,
                                   screenshots=excluded.screenshots,
                                   updated_at=excluded.updated_at""",
                            (
                                appid,
                                region,
                                language,
                                game_id,
                                game["name"],
                                game.get("developer"),
                                game.get("detail_description"),
                                game.get("game_description"),
                                game.get("content_rating"),
                                game.get("price"),
                                game.get("currency"),
                                game.get("discount"),
                                json.dumps(
                                    game.get("store_categories", []),
                                    ensure_ascii=False,
                                ),
                                game.get("header_image"),
                                json.dumps(
                                    game.get("screenshots", []),
                                    ensure_ascii=False,
                                ),
                                collected_at,
                            ),
                        )

                        await db.execute(
                            """INSERT INTO steam_chart_entries
                               (game_id, appid, region, chart_key,
                                chart_name, chart_date, rank, updated_at)
                               VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                               ON CONFLICT(game_id, chart_key, region, chart_date)
                               DO UPDATE SET
                                   appid=excluded.appid,
                                   chart_name=excluded.chart_name,
                                   rank=excluded.rank,
                                   updated_at=excluded.updated_at""",
                            (
                                game_id,
                                appid,
                                region,
                                category,
                                category_name,
                                chart_date,
                                rank,
                                collected_at,
                            ),
                        )

                    # 检查本次采集的所有游戏是否都有正确榜单关联
                    expected_appids = {
                        str(game["appid"]) for game in games
                    }

                    if len(expected_appids) != len(games):
                        raise RuntimeError(
                            f"Steam榜单存在重复App ID：{category}"
                        )

                    placeholders = ",".join(
                        "?" for _ in expected_appids
                    )

                    cursor = await db.execute(
                        f"""
                        SELECT COUNT(DISTINCT e.appid)
                        FROM steam_chart_entries e
                        JOIN games g
                          ON g.id=e.game_id
                         AND g.package_id=e.appid
                        WHERE e.region=?
                          AND e.chart_key=?
                          AND e.chart_date=?
                          AND e.appid IN ({placeholders})
                        """,
                        (
                            region,
                            category,
                            chart_date,
                            *sorted(expected_appids),
                        ),
                    )

                    linked_count = (await cursor.fetchone())[0]

                    if linked_count != len(expected_appids):
                        raise RuntimeError(
                            f"Steam榜单关联不完整：{category}，"
                            f"采集数量={len(expected_appids)}，"
                            f"关联数量={linked_count}"
                        )

                    await db.execute(
                        """UPDATE collection_runs
                           SET finished_at=?, found_count=?,
                               inserted_count=?, status='success'
                           WHERE id=?""",
                        (
                            now_utc(),
                            len(games),
                            inserted,
                            run_id,
                        ),
                    )

                    await db.commit()

                log.info(
                    "Steam采集完成 region=%s category=%s "
                    "found=%s inserted=%s updated=%s "
                    "detail_cache=%s",
                    region,
                    category,
                    len(games),
                    inserted,
                    updated,
                    len(detail_cache),
                )

            except Exception as exc:
                log.exception("Steam采集失败：%s", source_name)

                async with aiosqlite.connect(db_path, timeout=30) as db:
                    await db.execute(
                        """UPDATE collection_runs
                           SET finished_at=?, status='failed', error=?
                           WHERE id=?""",
                        (now_utc(), str(exc)[:1000], run_id),
                    )
                    await db.commit()


async def steam_collect_loop(db_path):
    while True:
        try:
            log.info("开始 Steam 五地区自动采集")
            await collect_steam_once(db_path)
        except Exception:
            log.exception("Steam采集任务异常")

        await asyncio.sleep(STEAM_INTERVAL)
