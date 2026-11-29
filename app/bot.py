
import os, asyncio, logging
from pathlib import Path
from urllib.parse import urlparse
import aiosqlite
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandStart
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup, KeyboardButton
from aiogram.utils.keyboard import InlineKeyboardBuilder
from app.collector import collect_loop, publish_loop, google_play_collect_loop
from app.steam import steam_collect_loop
from app.details import detail_collect_loop, zh_detail_collect_loop
from app.epic import epic_collect_loop, epic_zh_detail_loop
from app.epic_catalog import (epic_catalog_collect_loop, epic_catalog_zh_detail_loop)

TOKEN = os.environ["BOT_TOKEN"]
ADMINS = {x.strip() for x in os.getenv("ADMIN_IDS","").split(",") if x.strip()}
DB = os.getenv("DB_PATH","/app/data/games.sqlite3")
logging.basicConfig(level=logging.INFO)
bot = Bot(TOKEN)
dp = Dispatcher()
USER_FLOW = {}


STEAM_IMAGE_HOSTS = (
    "steamstatic.com",
    "steamusercontent.com",
    "steamcdn-a.akamaihd.net",
)

def safe_steam_image_url(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = urlparse(value.strip())
        host = (parsed.hostname or "").lower()
        if parsed.scheme != "https":
            return None
        if not any(
            host == domain or host.endswith("." + domain)
            for domain in STEAM_IMAGE_HOSTS
        ):
            return None
        return value.strip()
    except (ValueError, TypeError):
        return None


LANGS = {
"en": ["Discover Telegram, mobile and PC games.","Search","New games","Categories","Favorites","Submit game","Help"],
"zh": ["发现 Telegram、手机和 PC 游戏。","搜索","最新游戏","分类","收藏","提交游戏","帮助"],
"zh-TW": ["探索 Telegram、手機與 PC 遊戲。","搜尋","最新遊戲","分類","收藏","提交遊戲","說明"],
"es": ["Descubre juegos de Telegram, móvil y PC.","Buscar","Nuevos","Categorías","Favoritos","Enviar juego","Ayuda"],
"pt": ["Descubra jogos de Telegram, celular e PC.","Buscar","Novos","Categorias","Favoritos","Enviar jogo","Ajuda"],
"ja": ["Telegram・モバイル・PCゲームを発見。","検索","新着","カテゴリ","お気に入り","ゲーム投稿","ヘルプ"],
"ko": ["텔레그램, 모바일, PC 게임 발견.","검색","신규","카테고리","즐겨찾기","게임 제출","도움말"],
"ru": ["Откройте игры Telegram, мобильные и ПК.","Поиск","Новинки","Категории","Избранное","Предложить игру","Помощь"],
"fr": ["Découvrez des jeux Telegram, mobile et PC.","Rechercher","Nouveaux","Catégories","Favoris","Proposer un jeu","Aide"],
"de": ["Entdecke Telegram-, Mobile- und PC-Spiele.","Suchen","Neu","Kategorien","Favoriten","Spiel einreichen","Hilfe"]
}
def norm(code):
    if not code: return "en"
    if code.lower().startswith(("zh-tw","zh-hk")): return "zh-TW"
    p=code.split("-")[0].lower()
    return p if p in LANGS else "en"
async def initdb():
    Path(DB).parent.mkdir(parents=True, exist_ok=True)

    async with aiosqlite.connect(DB, timeout=30) as c:
        await c.execute("PRAGMA journal_mode=WAL")
        await c.executescript("""
        CREATE TABLE IF NOT EXISTS users(
            uid INTEGER PRIMARY KEY,
            lang TEXT
        );

        CREATE TABLE IF NOT EXISTS games(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            platform TEXT,
            name TEXT,
            category TEXT,
            url TEXT,
            description TEXT,
            source TEXT,
            status TEXT DEFAULT 'pending',
            region TEXT DEFAULT 'unknown',
            source_type TEXT DEFAULT 'manual',
            collected_at TEXT,
            published_at TEXT
        );

        CREATE TABLE IF NOT EXISTS favorites(
            uid INTEGER,
            gid INTEGER,
            PRIMARY KEY(uid, gid)
        );

        CREATE TABLE IF NOT EXISTS collection_runs(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source TEXT NOT NULL,
            region TEXT NOT NULL,
            started_at TEXT NOT NULL,
            finished_at TEXT,
            found_count INTEGER DEFAULT 0,
            inserted_count INTEGER DEFAULT 0,
            status TEXT DEFAULT 'running',
            error TEXT
        );

        CREATE TABLE IF NOT EXISTS publish_log(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            game_id INTEGER NOT NULL,
            channel TEXT NOT NULL,
            message_id INTEGER,
            published_at TEXT,
            status TEXT NOT NULL,
            error TEXT
        );
        """)

        cursor = await c.execute("PRAGMA table_info(games)")
        existing = {row[1] for row in await cursor.fetchall()}

        migrations = {
            "region": "TEXT DEFAULT 'unknown'",
            "source_type": "TEXT DEFAULT 'manual'",
            "collected_at": "TEXT",
            "published_at": "TEXT",
            "package_id": "TEXT",
            "epic_namespace": "TEXT",
            "rank": "INTEGER",
            "chart_date": "TEXT",
            "google_play_free_rank": "INTEGER",
            "google_play_free_date": "TEXT",
            "google_play_paid_rank": "INTEGER",
            "google_play_paid_date": "TEXT",
            "developer": "TEXT",
            "detail_description": "TEXT",
            "rating": "REAL",
            "rating_count": "INTEGER",
            "price": "REAL",
            "currency": "TEXT",
            "icon_url": "TEXT",
            "screenshots": "TEXT",
            "installs": "TEXT",
            "content_rating": "TEXT",
            "detail_updated_at": "TEXT",
            "detail_status": "TEXT DEFAULT 'pending'",
            "detail_error": "TEXT",
            "name_zh": "TEXT",
            "description_zh": "TEXT",
            "zh_status": "TEXT DEFAULT 'pending'",
            "zh_updated_at": "TEXT",
            "zh_error": "TEXT",
        }

        for column, definition in migrations.items():
            if column not in existing:
                await c.execute(
                    f"ALTER TABLE games ADD COLUMN {column} {definition}"
                )

        await c.commit()

async def lang(uid, code=None):
    async with aiosqlite.connect(DB, timeout=30) as c:
        r=await (await c.execute("SELECT lang FROM users WHERE uid=?",(uid,))).fetchone()
        if r: return r[0]
        x = norm(code)
        await c.execute(
            """
            INSERT INTO users(uid, lang, steam_region)
            VALUES(?, ?, 'us')
            ON CONFLICT(uid) DO UPDATE SET lang=excluded.lang
            """,
            (uid, x)
        )
        await c.commit()
        return x


async def get_steam_region(uid):
    async with aiosqlite.connect(DB, timeout=30) as db:
        row = await (await db.execute(
            "SELECT steam_region FROM users WHERE uid=?",
            (uid,)
        )).fetchone()

        if row and row[0] in {"cn", "us", "jp", "kr", "gb"}:
            return row[0]

        await db.execute(
            """
            INSERT INTO users(uid, lang, steam_region)
            VALUES(?, 'zh', 'us')
            ON CONFLICT(uid) DO NOTHING
            """,
            (uid,)
        )
        await db.commit()
        return "us"
def menu(l, uid=None):
    keyboard = [
        [KeyboardButton(text="搜索游戏"), KeyboardButton(text="最新收录"), KeyboardButton(text="游戏分类"), KeyboardButton(text="我的收藏")],
        [KeyboardButton(text="提交游戏"), KeyboardButton(text="使用帮助"), KeyboardButton(text="Telegram游戏"), KeyboardButton(text="苹果 iOS 游戏")],
        [KeyboardButton(text="安卓 Google Play 游戏"), KeyboardButton(text="PC电脑游戏"), KeyboardButton(text="Steam游戏"), KeyboardButton(text="Epic游戏")],
        [KeyboardButton(text="Steam地区")],
    ]
    if uid is not None and str(uid) in ADMINS:
        keyboard.append([KeyboardButton(text="待审核游戏")])
    return ReplyKeyboardMarkup(
        keyboard=keyboard,
        resize_keyboard=True,
        is_persistent=True,
        input_field_placeholder="选择功能"
    )

@dp.message(F.text == "搜索游戏")
async def menu_search(m):
    USER_FLOW[m.from_user.id] = {"mode": "search"}
    await m.answer("请输入游戏名称，直接发送即可搜索。发送“取消”可退出。")

@dp.message(F.text == "最新收录")
async def menu_new(m):
    await new_games(m)

@dp.message(F.text == "游戏分类")
async def menu_categories(m):
    await cats(m)

@dp.message(F.text == "我的收藏")
async def menu_favorites(m):
    await favs(m)

@dp.message(F.text == "提交游戏")
async def menu_submit(m):
    USER_FLOW[m.from_user.id] = {"mode": "submit", "values": []}
    await m.answer("开始提交游戏。\n第 1 步：请输入平台（telegram、android、ios 或 pc）。发送“取消”可退出。")

@dp.message(F.text == "使用帮助")
async def menu_help(m):
    await m.answer(
        "使用说明：\n"
        "搜索游戏：点击后输入游戏名称。\n"
        "最新收录：查看已审核游戏。\n"
        "游戏分类：查看游戏分类。\n"
        "我的收藏：查看已收藏游戏。\n"
        "提交游戏：按提示逐项填写资料。\n"
        "管理员可使用“待审核游戏”按钮处理提交。"
    )


# 本地中文游戏词库：不调用外部 AI API
GAME_NAMES_ZH = {
    "gamee": "Gamee",
    "catizen": "Catizen（猫咪游戏）",
    "roblox": "罗布乐思（Roblox）",
    "monopoly go!": "地产大亨 GO!",
    "clash of clans": "部落冲突",
    "counter-strike 2": "反恐精英 2",
    "dota 2": "刀塔 2",
    "pubg: battlegrounds": "绝地求生",
    "apex legends": "Apex 英雄",
    "marvel rivals": "漫威争锋",
}

GAME_DESC_ZH = {
    "gamee": "提供多种休闲小游戏的平台。",
    "catizen": "以猫咪为主题的 Telegram 游戏，结合养成与互动玩法。",
    "roblox": "在线游戏平台，玩家可以体验和创作不同类型的游戏。",
    "monopoly go!": "以地产大亨为主题的移动休闲游戏。",
    "clash of clans": "建设村庄、训练军队并与其他玩家进行策略对战。",
    "counter-strike 2": "以团队对抗为核心的第一人称战术射击游戏。",
    "dota 2": "以英雄选择、团队协作和策略对抗为核心的 MOBA 游戏。",
    "pubg: battlegrounds": "大型多人战术竞技游戏，玩家在地图中搜集装备并争取生存到最后。",
    "apex legends": "以英雄技能和团队配合为特色的大逃杀射击游戏。",
    "marvel rivals": "以漫威英雄为角色的团队 PvP 对战游戏。",
}

PLATFORM_ZH = {
    "pc": "电脑游戏",
    "android": "安卓游戏",
    "ios": "苹果 iOS 游戏",
    "telegram": "Telegram 游戏",
}

CATEGORY_ZH = {
    "battle royale": "大逃杀",
    "moba": "多人在线战术竞技",
    "action": "动作",
    "strategy": "策略",
    "casual": "休闲",
    "shooter": "射击",
    "rpg": "角色扮演",
    "simulation": "模拟",
}

def localized_game(name, platform, category, description):
    key = (name or "").strip().lower()
    display_name = GAME_NAMES_ZH.get(key, name or "未命名游戏")
    if display_name != name:
        display_name = f"{display_name}（{name}）"
    display_platform = PLATFORM_ZH.get((platform or "").lower(), platform or "未知平台")
    display_category = CATEGORY_ZH.get((category or "").lower(), category or "未分类")
    display_description = GAME_DESC_ZH.get(key, "暂无中文介绍，正在补充资料。")
    return display_name, display_platform, display_category, display_description

async def search_games(query, uid):
    q = query.strip().casefold()
    region = await get_steam_region(uid)

    async with aiosqlite.connect(DB, timeout=30) as db:
        rows = await (await db.execute(
            """SELECT g.id, g.platform, g.name, g.category,
                      g.url, g.description, g.source, srd.name
               FROM games g
               LEFT JOIN steam_region_details srd
                 ON srd.appid = g.package_id
                AND srd.region = ?
                AND g.source_type = 'steam'
               WHERE g.status='approved'
               ORDER BY g.id DESC""",
            (region,)
        )).fetchall()

    result = []
    for row in rows:
        game_row = row[:7]
        _, platform, name, category, _, description, _ = game_row
        regional_name = row[7] or ""

        zh_name, zh_platform, zh_category, zh_desc = localized_game(
            name, platform, category, description
        )
        is_steam = (
            "steam" in str(game_row[6] or "").lower()
            and str(platform or "").lower() == "pc"
        )

        if is_steam:
            searchable = [
                regional_name,
                category or "",
                platform or "",
                zh_platform,
                zh_category,
            ]
        else:
            searchable = [
                name or "", category or "", description or "",
                zh_name, zh_platform, zh_category, zh_desc,
            ]

        if any(q in str(value).casefold() for value in searchable):
            result.append(game_row)

        if len(result) >= 10:
            break

    return result


async def listgames(m, rows):
    import html
    import json

    if not rows:
        await m.answer("暂时没有已审核通过的游戏。")
        return

    for g in rows:
        gid, plat, name, cat, url, desc, source = g

        async with aiosqlite.connect(DB, timeout=30) as db:
            detail = await (await db.execute(
                """SELECT developer, detail_description, rating,
                          rating_count, price, currency, icon_url,
                          screenshots, installs, content_rating,
                          detail_status
                   FROM games WHERE id=?""",
                (gid,)
            )).fetchone()

        detail = detail or (None,) * 11
        developer, detail_desc, rating, rating_count, price, currency, icon_url, screenshots, installs, content_rating, detail_status = detail

        is_steam = (
            str(plat or "").lower() == "steam"
            or (
                str(plat or "").lower() == "pc"
                and "steam" in str(source or "").lower()
            )
        )
        selected_region = None
        region_detail_missing = False
        regional_name = None
        regional_discount = None

        if is_steam:
            selected_region = await get_steam_region(m.from_user.id)
            async with aiosqlite.connect(DB, timeout=30) as db:
                regional = await (await db.execute(
                    """
                    SELECT name, developer, detail_description,
                           content_rating, price, currency, discount,
                           header_image, screenshots
                    FROM steam_region_details
                    WHERE appid = (
                        SELECT package_id FROM games WHERE id=?
                    )
                    AND region=?
                    """,
                    (gid, selected_region)
                )).fetchone()

            if regional:
                (
                    regional_name, developer, detail_desc,
                    content_rating, price, currency, regional_discount,
                    icon_url, screenshots
                ) = regional

                rating = None
                rating_count = None
                installs = None
            else:
                # 不允许把 games 表中其他地区的价格冒充当前地区价格
                developer = None
                detail_desc = None
                content_rating = None
                price = None
                currency = None
                icon_url = None
                screenshots = None
                rating = None
                rating_count = None
                installs = None
                region_detail_missing = True

        b = InlineKeyboardBuilder()
        b.button(text="☆ 收藏", callback_data=f"fav:{gid}")
        if url:
            b.button(text="打开游戏", url=url)
        b.adjust(2)

        zh_name, zh_platform, zh_category, zh_desc = localized_game(
            name, plat, cat, desc
        )

        if is_steam:
            if regional_name:
                zh_name, zh_platform, zh_category, zh_desc = localized_game(
                    regional_name, plat, cat, ""
                )
            else:
                zh_name = "Steam游戏（当前地区详情待采集）"
                zh_desc = ""

        lines = [
            f"<b>{html.escape(str(zh_name))}</b>",
            f"{html.escape(str(zh_platform))} · {html.escape(str(zh_category))}",
        ]

        if is_steam and selected_region:
            lines.append(
                "Steam地区：" + html.escape(STEAM_REGIONS[selected_region])
            )

        if region_detail_missing:
            lines.append("该地区详情尚未采集，暂不显示价格和地区详情。")

        chart_summary = await steam_chart_summary(gid, selected_region if is_steam else None)
        if chart_summary:
            lines.extend(["", html.escape(chart_summary)])

        if developer:
            lines.append("开发商：" + html.escape(str(developer)))
        if rating is not None:
            lines.append(f"评分：{float(rating):.1f}")
        if rating_count:
            lines.append("评价数：" + html.escape(str(rating_count)))
        if installs:
            lines.append("安装量：" + html.escape(str(installs)))
        if price is not None:
            price_text = "免费" if float(price) == 0 else f"{price} {currency or ''}"
            if regional_discount is not None and float(regional_discount) > 0:
                price_text += f"（折扣 {float(regional_discount):g}%）"
            lines.append("价格：" + html.escape(price_text))
        if content_rating:
            lines.append("内容分级：" + html.escape(str(content_rating)))

        description = (
            detail_desc or "该地区详情尚未采集。"
            if is_steam
            else detail_desc or zh_desc or "详情资料正在补充。"
        )
        lines.extend([
            "",
            html.escape(str(description)[:2500]),
            "",
            "英文名称：" + html.escape(str(
                regional_name if is_steam else (name or "")
            )) if (not is_steam or regional_name) else "",
            "来源：" + html.escape(str(source or "未提供")),
        ])

        if not is_steam and detail_status != "success":
            lines.extend(["", "详情状态：正在补充资料"])

        if screenshots:
            try:
                images = json.loads(screenshots)
                if not isinstance(images, list):
                    images = []
                if is_steam:
                    images = [
                        safe_steam_image_url(item) for item in images
                    ]
                    images = [item for item in images if item]
                if images:
                    lines.extend(["", "游戏截图："])
                    for i, image_url in enumerate(images[:3]):
                        safe_url = html.escape(str(image_url), quote=True)
                        lines.append(
                            f'<a href="{safe_url}">截图 {i + 1}</a >'
                        )
            except (ValueError, TypeError):
                pass

        if is_steam:
            icon_url = safe_steam_image_url(icon_url)

        if icon_url:
            try:
                await m.answer_photo(
                    photo=icon_url,
                    caption=f"<b>{html.escape(str(zh_name))}</b>",
                    parse_mode="HTML"
                )
            except Exception:
                pass

        await m.answer(
            "\n".join(lines),
            parse_mode="HTML",
            reply_markup=b.as_markup()
        )


async def steam_chart_summary(game_id, region=None):
    async with aiosqlite.connect(DB, timeout=30) as db:
        try:
            rows = await (await db.execute(
                """
                SELECT e.chart_name, e.rank, e.region
                FROM steam_chart_entries e
                WHERE e.game_id=?
                  AND (? IS NULL OR e.region=?)
                  AND e.chart_date=(
                      SELECT MAX(x.chart_date)
                      FROM steam_chart_entries x
                      WHERE x.game_id=e.game_id
                        AND x.chart_key=e.chart_key
                        AND x.region=e.region
                  )
                ORDER BY e.chart_key
                """,
                (game_id, region, region)
            )).fetchall()
        except aiosqlite.OperationalError:
            return ""

    if not rows:
        return ""

    labels = []
    region_labels = {
        "cn": "中国大陆区",
        "us": "美国区",
        "jp": "日本区",
        "kr": "韩国区",
        "gb": "英国区",
    }
    for chart_name, rank, region in rows:
        region_name = region_labels.get(region, str(region))
        labels.append(f"• {chart_name}：第 {rank} 名（{region_name}）")

    return "Steam榜单归属：\n" + "\n".join(labels)


@dp.message(CommandStart())
async def start(m):
    l=await lang(m.from_user.id,m.from_user.language_code)
    await m.answer("欢迎使用 Global Game Radar！发现 Telegram、手机和 PC 游戏。",reply_markup=menu(l, m.from_user.id))
@dp.callback_query(F.data=="searchhelp")
async def sh(c):
    await c.answer()
    await c.message.answer("请点击底部“搜索游戏”按钮后输入游戏名称。")
@dp.callback_query(F.data=="submithelp")
async def suh(c):
    await c.answer()
    await c.message.answer("请点击底部“提交游戏”按钮，按提示逐项填写。")
@dp.callback_query(F.data=="help")
async def hp(c):
    await c.answer()
    await c.message.answer("使用帮助：点击底部中文按钮即可操作，无需输入英文命令。")
@dp.callback_query(F.data=="new")
async def cbnew(c):
    await c.answer()
    await new_games(c.message)
@dp.callback_query(F.data=="categories")
async def cbcat(c):
    await c.answer()
    await cats(c.message)
@dp.callback_query(F.data=="favorites")
async def cbfav(c):
    await c.answer()
    await favs(c.message)
@dp.message(Command("language"))
async def choose(m):
    b=InlineKeyboardBuilder()
    labels=[("en","English"),("zh","简体中文"),("zh-TW","繁體中文"),("es","Español"),("pt","Português"),("ja","日本語"),("ko","한국어"),("ru","Русский"),("fr","Français"),("de","Deutsch")]
    for code,label in labels: b.button(text=label,callback_data=f"lang:{code}")
    b.adjust(2)
    await m.answer("请选择机器人语言：",reply_markup=b.as_markup())
@dp.callback_query(F.data.startswith("lang:"))
async def setlang(c):
    x=c.data.split(":",1)[1]
    async with aiosqlite.connect(DB, timeout=30) as db:
        await db.execute(
            """
            INSERT INTO users(uid, lang, steam_region)
            VALUES(?, ?, 'us')
            ON CONFLICT(uid) DO UPDATE SET lang=excluded.lang
            """,
            (c.from_user.id, x)
        )
        await db.commit()
    await c.answer("语言设置已保存")
    await c.message.answer("语言设置已更新。欢迎使用 Global Game Radar！",reply_markup=menu(x, c.from_user.id))


STEAM_REGIONS = {
    "cn": "中国大陆",
    "us": "美国",
    "jp": "日本",
    "kr": "韩国",
    "gb": "英国",
}


@dp.message(F.text == "Steam地区")
async def choose_steam_region(m):
    current = await get_steam_region(m.from_user.id)
    b = InlineKeyboardBuilder()
    for code, label in STEAM_REGIONS.items():
        suffix = "（当前）" if code == current else ""
        b.button(
            text=label + suffix,
            callback_data=f"steam_region:{code}"
        )
    b.adjust(2)
    await m.answer(
        f"当前 Steam 默认地区：{STEAM_REGIONS[current]}\n请选择新的默认地区：",
        reply_markup=b.as_markup()
    )


@dp.callback_query(F.data.startswith("steam_region:"))
async def set_steam_region(c):
    region = c.data.split(":", 1)[1]
    if region not in STEAM_REGIONS:
        return await c.answer("地区参数无效", show_alert=True)

    async with aiosqlite.connect(DB, timeout=30) as db:
        await db.execute(
            """
            INSERT INTO users(uid, lang, steam_region)
            VALUES(?, 'zh', ?)
            ON CONFLICT(uid) DO UPDATE SET steam_region=excluded.steam_region
            """,
            (c.from_user.id, region)
        )
        await db.commit()

    await c.answer("Steam 地区已保存")
    await c.message.answer(
        f"Steam 默认地区已切换为：{STEAM_REGIONS[region]}。"
    )
@dp.message(Command("search"))
async def search(m):
    q = m.text.partition(" ")[2].strip()
    if not q:
        return await m.answer("请点击底部“搜索游戏”按钮后输入游戏名称。")
    rows = await search_games(q, m.from_user.id)
    await listgames(m, rows)
async def new_games(m):
    async with aiosqlite.connect(DB, timeout=30) as c:
        rows=await (await c.execute("SELECT id,platform,name,category,url,description,source FROM games WHERE status='approved' ORDER BY id DESC LIMIT 10")).fetchall()
    await listgames(m,rows)
@dp.message(Command("new"))
async def new(m): await new_games(m)
async def cats(m):
    async with aiosqlite.connect(DB, timeout=30) as c:
        rows = await (await c.execute(
            "SELECT DISTINCT category FROM games WHERE status='approved' ORDER BY category"
        )).fetchall()

    names = []
    for row in rows:
        raw = (row[0] or "").strip()
        translated = CATEGORY_ZH.get(raw.lower(), raw if raw in CATEGORY_ZH.values() else "其他分类")
        if translated and translated not in names:
            names.append(translated)

    await m.answer(
        "游戏分类：\n" + ("\n".join("• " + x for x in names)
        if names else "暂时还没有游戏分类。")
    )

@dp.message(Command("categories"))
async def categories(m): await cats(m)
async def favs(m):
    async with aiosqlite.connect(DB, timeout=30) as c:
        rows=await (await c.execute("SELECT g.id,g.platform,g.name,g.category,g.url,g.description,g.source FROM games g JOIN favorites f ON f.gid=g.id WHERE f.uid=? AND g.status='approved'",(m.from_user.id,))).fetchall()
    await listgames(m,rows)
@dp.message(Command("favorites"))
async def favorites(m): await favs(m)
@dp.callback_query(F.data.startswith("fav:"))
async def favorite(c):
    gid=int(c.data.split(":")[1])
    async with aiosqlite.connect(DB, timeout=30) as db:
        r=await (await db.execute("SELECT 1 FROM favorites WHERE uid=? AND gid=?",(c.from_user.id,gid))).fetchone()
        if r: await db.execute("DELETE FROM favorites WHERE uid=? AND gid=?",(c.from_user.id,gid))
        else: await db.execute("INSERT OR IGNORE INTO favorites VALUES(?,?)",(c.from_user.id,gid))
        await db.commit()
    await c.answer("已取消收藏" if r else "已加入收藏")
def parse(raw):
    p=raw.split("|",5)
    return [x.strip() for x in p] if len(p)==6 and all(x.strip() for x in p[:4]) else None
async def add(raw):
    p=parse(raw)
    if not p: return False
    async with aiosqlite.connect(DB, timeout=30) as c:
        await c.execute(
            """INSERT INTO games
               (platform, name, category, url, description, source,
                status, collected_at)
               VALUES (?, ?, ?, ?, ?, ?, 'pending', datetime('now'))""",
            p,
        )
        await c.commit()
    return True
@dp.message(Command("submit"))
async def submit(m):
    if not await add(m.text.partition(" ")[2]): return await m.answer("格式错误，请使用：/submit PLATFORM|NAME|CATEGORY|URL|DESCRIPTION|SOURCE_URL")
    await m.answer("提交成功，已进入管理员审核队列。")
@dp.message(Command("addgame"))
async def addgame(m):
    if str(m.from_user.id) not in ADMINS: return
    if not await add(m.text.partition(" ")[2]): return await m.answer("格式错误，请使用：/addgame PLATFORM|NAME|CATEGORY|URL|DESCRIPTION|SOURCE_URL")
    await m.answer("已加入审核队列，请点击管理员菜单中的“待审核游戏”按钮查看。")
@dp.message(Command("pending"))
async def pending(m, page=0, admin_id=None):
    if str(admin_id if admin_id is not None else m.from_user.id) not in ADMINS:
        return

    page_size = 10
    page = max(0, int(page))

    async with aiosqlite.connect(DB, timeout=30) as db:
        total = (await (await db.execute(
            "SELECT COUNT(*) FROM games WHERE status='pending'"
        )).fetchone())[0]

        pages = max(1, (total + page_size - 1) // page_size)
        page = min(page, pages - 1)

        rows = await (await db.execute(
            "SELECT id,name,platform,category,url FROM games "
            "WHERE status='pending' ORDER BY id DESC LIMIT ? OFFSET ?",
            (page_size, page * page_size)
        )).fetchall()

    if not rows:
        return await m.answer("目前没有待审核的游戏。")

    for gid, name, plat, cat, url in rows:
        zh_name, zh_platform, zh_category, _ = localized_game(
            name, plat, cat, ""
        )
        chart_summary = await steam_chart_summary(gid)
        chart_text = f"\n{chart_summary}" if chart_summary else ""

        b = InlineKeyboardBuilder()
        b.button(text="通过审核", callback_data=f"review:approved:{gid}")
        b.button(text="拒绝审核", callback_data=f"review:rejected:{gid}")
        b.adjust(2)

        await m.answer(
            f"待审核游戏 #{gid}\n{zh_name}\n"
            f"{zh_platform} · {zh_category}{chart_text}\n"
            f"游戏链接：{url or '未提供'}",
            reply_markup=b.as_markup()
        )

    nav = InlineKeyboardBuilder()
    if page > 0:
        nav.button(text="上一页", callback_data=f"pending_page:全部:{page - 1}")
    if page + 1 < pages:
        nav.button(text="下一页", callback_data=f"pending_page:全部:{page + 1}")
    nav.adjust(2)

    await m.answer(
        f"全部待审核：第 {page + 1}/{pages} 页，共 {total} 款。",
        reply_markup=nav.as_markup() if page > 0 or page + 1 < pages else None
    )


@dp.callback_query(F.data.startswith("review:"))
async def review(c):
    if str(c.from_user.id) not in ADMINS:
        return await c.answer("无权执行此操作", show_alert=True)

    _, status, gid = c.data.split(":")
    if status not in ("approved", "rejected"):
        return await c.answer("无效的审核操作", show_alert=True)

    async with aiosqlite.connect(DB, timeout=30) as db:
        cursor = await db.execute(
            "UPDATE games SET status=?, approved_at=CASE WHEN ?='approved' THEN datetime('now') ELSE approved_at END WHERE id=? AND status='pending'",
            (status, status, int(gid))
        )
        await db.commit()
        changed = cursor.rowcount

    if changed:
        result = "审核通过" if status == "approved" else "已拒绝"
    else:
        result = "该游戏已处理或记录不存在"

    try:
        await c.message.delete()
    except Exception:
        pass

    await c.answer(result)


@dp.message(F.text == "待审核游戏")
async def menu_pending(m):
    if str(m.from_user.id) not in ADMINS:
        return await m.answer("无权使用此功能。")
    await pending(m)



PLATFORM_FILTERS = {
    "Telegram游戏": "platform='telegram'",
    "苹果 iOS 游戏": "platform='ios'",
    "安卓 Google Play 游戏": "platform='android' AND source_type='google_play'",
    "PC电脑游戏": "platform='pc'",
    "Steam游戏": "(lower(platform)='steam' OR (lower(platform)='pc' AND (lower(coalesce(source_type,'')) LIKE '%steam%' OR lower(coalesce(source,'')) LIKE '%steam%')))",
    "Epic游戏": "(lower(platform)='epic' OR (lower(platform)='pc' AND (lower(coalesce(source_type,'')) LIKE '%epic%' OR lower(coalesce(source,'')) LIKE '%epic%')))",
}

async def platform_games(m, button, page=0, admin_id=None):
    condition = PLATFORM_FILTERS[button]
    is_admin = str(admin_id if admin_id is not None else m.from_user.id) in ADMINS

    if is_admin:
        page_size = 10
        page = max(0, int(page))

        async with aiosqlite.connect(DB, timeout=30) as db:
            total = (await (await db.execute(
                f"SELECT COUNT(*) FROM games WHERE status='pending' AND ({condition})"
            )).fetchone())[0]

            pages = max(1, (total + page_size - 1) // page_size)
            page = min(page, pages - 1)

            rows = await (await db.execute(
                "SELECT id,name,platform,category,url FROM games "
                f"WHERE status='pending' AND ({condition}) "
                "ORDER BY id DESC LIMIT ? OFFSET ?",
                (page_size, page * page_size)
            )).fetchall()

        if not rows:
            return await m.answer(f"{button}：目前没有待审核游戏。")

        for gid, name, plat, cat, url in rows:
            zh_name, zh_platform, zh_category, _ = localized_game(
                name, plat, cat, ""
            )
            chart_summary = await steam_chart_summary(gid)
            chart_text = f"\n{chart_summary}" if chart_summary else ""

            b = InlineKeyboardBuilder()
            b.button(text="通过审核", callback_data=f"review:approved:{gid}")
            b.button(text="拒绝审核", callback_data=f"review:rejected:{gid}")
            b.adjust(2)

            await m.answer(
                f"待审核游戏 #{gid}\n{zh_name}\n"
                f"{zh_platform} · {zh_category}{chart_text}\n"
                f"游戏链接：{url or '未提供'}",
                reply_markup=b.as_markup()
            )

        nav = InlineKeyboardBuilder()
        if page > 0:
            nav.button(
                text="上一页",
                callback_data=f"pending_page:{button}:{page - 1}"
            )
        if page + 1 < pages:
            nav.button(
                text="下一页",
                callback_data=f"pending_page:{button}:{page + 1}"
            )
        nav.adjust(2)

        await m.answer(
            f"{button}待审核：第 {page + 1}/{pages} 页，共 {total} 款。",
            reply_markup=nav.as_markup() if page > 0 or page + 1 < pages else None
        )
    else:
        async with aiosqlite.connect(DB, timeout=30) as db:
            rows = await (await db.execute(
                "SELECT id,platform,name,category,url,description,source "
                f"FROM games WHERE status='approved' AND {condition} "
                "ORDER BY id DESC LIMIT 20"
            )).fetchall()

        if not rows:
            return await m.answer(f"{button}：目前暂无已审核游戏。")

        await listgames(m, rows)


@dp.callback_query(F.data.startswith("pending_page:"))
async def pending_page(c):
    if str(c.from_user.id) not in ADMINS:
        return await c.answer("无权使用此功能", show_alert=True)

    try:
        _, button, page_text = c.data.split(":", 2)
        page = int(page_text)
        if (button != "全部" and button not in PLATFORM_FILTERS) or page < 0:
            raise ValueError
    except (ValueError, TypeError):
        return await c.answer("分页参数无效", show_alert=True)

    await c.answer()
    if button == "全部":
        await pending(c.message, page, admin_id=c.from_user.id)
    else:
        await platform_games(c.message, button, page, admin_id=c.from_user.id)


@dp.message(F.text.in_(list(PLATFORM_FILTERS.keys())))
async def menu_platform(m):
    await platform_games(m, m.text)

@dp.message(F.text)
async def handle_user_flow(m):
    uid = m.from_user.id
    state = USER_FLOW.get(uid)
    if not state or not m.text:
        return

    raw = m.text.strip()
    if raw == "取消":
        USER_FLOW.pop(uid, None)
        return await m.answer("已取消当前操作。")

    if state["mode"] == "search":
        USER_FLOW.pop(uid, None)
        rows = await search_games(raw, uid)
        return await listgames(m, rows)

    if state["mode"] == "submit":
        prompts = [
            "第 2 步：请输入游戏名称。",
            "第 3 步：请输入游戏分类。",
            "第 4 步：请输入官方游戏链接。",
            "第 5 步：请输入游戏介绍。",
            "第 6 步：请输入来源链接；没有来源可填写“无”。"
        ]
        values = state["values"]
        values.append(raw)

        if len(values) < 6:
            return await m.answer(prompts[len(values)-1])

        USER_FLOW.pop(uid, None)
        if not await add("|".join(values)):
            return await m.answer("资料格式不正确，请重新点击“提交游戏”按钮。")

        return await m.answer("提交成功，已进入管理员审核队列。审核通过后即可被搜索和浏览。")

async def main():
    await initdb()
    collector_task = asyncio.create_task(collect_loop(DB))
    google_play_task = asyncio.create_task(google_play_collect_loop(DB))
    steam_task = asyncio.create_task(steam_collect_loop(DB))
    epic_task = asyncio.create_task(epic_collect_loop(DB))
    epic_zh_task = asyncio.create_task(epic_zh_detail_loop(DB))
    catalog_task = asyncio.create_task(epic_catalog_collect_loop(DB))
    catalog_zh_task = asyncio.create_task(epic_catalog_zh_detail_loop(DB))
    detail_task = asyncio.create_task(detail_collect_loop(DB))
    zh_detail_task = asyncio.create_task(zh_detail_collect_loop(DB))
    publisher_task = asyncio.create_task(publish_loop(bot, DB))
    try:
        await dp.start_polling(bot)
    finally:
        collector_task.cancel()
        google_play_task.cancel()
        steam_task.cancel()
        epic_task.cancel()
        epic_zh_task.cancel()
        catalog_task.cancel()
        catalog_zh_task.cancel()
        detail_task.cancel()
        zh_detail_task.cancel()
        publisher_task.cancel()
        await asyncio.gather(
            collector_task, google_play_task, steam_task, detail_task,
            publisher_task, epic_task, epic_zh_task, catalog_task,
            catalog_zh_task, zh_detail_task,
            return_exceptions=True
        )

if __name__=="__main__": asyncio.run(main())
