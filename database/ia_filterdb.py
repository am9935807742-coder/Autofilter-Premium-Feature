
import logging
from struct import pack
import re
import base64
from uuid import uuid4
from pyrogram.file_id import FileId
from typing import Dict, List
from collections import defaultdict
from pymongo.errors import DuplicateKeyError
from umongo import Instance, Document, fields
from motor.motor_asyncio import AsyncIOMotorClient
from marshmallow import ValidationError
from info import *
from utils import get_settings, save_group_settings
from datetime import datetime, timedelta
import asyncio

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# Global cache for DB size
_db_stats_cache = {"timestamp": None, "primary_size": 0.0}

# Primary DB
client = AsyncIOMotorClient(DATABASE_URI)
db = client[DATABASE_NAME]
instance = Instance.from_db(db)

# Secondary DB
client2 = AsyncIOMotorClient(DATABASE_URI2)
db2 = client2[DATABASE_NAME]
instance2 = Instance.from_db(db2)


@instance.register
class Media(Document):
    file_id = fields.StrField(attribute="_id")
    file_ref = fields.StrField(allow_none=True)
    file_name = fields.StrField(required=True)
    file_size = fields.IntField(required=True)
    file_type = fields.StrField(allow_none=True)
    mime_type = fields.StrField(allow_none=True)
    caption = fields.StrField(allow_none=True)

    class Meta:
        indexes = ("$file_name",)
        collection_name = COLLECTION_NAME


@instance2.register
class Media2(Document):
    file_id = fields.StrField(attribute="_id")
    file_ref = fields.StrField(allow_none=True)
    file_name = fields.StrField(required=True)
    file_size = fields.IntField(required=True)
    file_type = fields.StrField(allow_none=True)
    mime_type = fields.StrField(allow_none=True)
    caption = fields.StrField(allow_none=True)

    class Meta:
        indexes = ("$file_name",)
        collection_name = COLLECTION_NAME


# Extra databases (3rd, 4th, 5th, 6th)
def _make_media_class(instance_obj, class_name):
    @instance_obj.register
    class _Media(Document):
        file_id = fields.StrField(attribute="_id")
        file_ref = fields.StrField(allow_none=True)
        file_name = fields.StrField(required=True)
        file_size = fields.IntField(required=True)
        file_type = fields.StrField(allow_none=True)
        mime_type = fields.StrField(allow_none=True)
        caption = fields.StrField(allow_none=True)

        class Meta:
            indexes = ("$file_name",)
            collection_name = COLLECTION_NAME

    _Media.__name__ = class_name
    _Media.__qualname__ = class_name
    return _Media


# All active databases
ALL_MEDIA = [Media]
ALL_DBS = [db]

if MULTIPLE_DB:
    ALL_MEDIA.append(Media2)
    ALL_DBS.append(db2)

    for _i, _uri in enumerate(EXTRA_DATABASE_URIS, start=3):
        try:
            _client = AsyncIOMotorClient(_uri)
            _db = _client[DATABASE_NAME]
            _instance = Instance.from_db(_db)
            _media_cls = _make_media_class(_instance, f"Media{_i}")

            globals()[f"client{_i}"] = _client
            globals()[f"db{_i}"] = _db
            globals()[f"instance{_i}"] = _instance
            globals()[f"Media{_i}"] = _media_cls

            ALL_MEDIA.append(_media_cls)
            ALL_DBS.append(_db)

        except Exception as e:
            logger.error(
                f"Could not set up database #{_i}, skipping it: {e}"
            )


# Size cache per database
_size_cache = {}


async def check_db_size(db_obj=None):
    """Return database size in MB. Cached for 10 minutes."""
    target = db if db_obj is None or not hasattr(db_obj, "command") else db_obj

    try:
        now = datetime.utcnow()
        cached = _size_cache.get(id(target))

        if cached is not None:
            stale = now - cached["timestamp"] > timedelta(minutes=10)
            if not stale and cached["size"] < 10.0:
                return cached["size"]

        stats = await target.command("dbstats")
        db_size_mb = (
            stats["dataSize"] + stats["indexSize"]
        ) / (1024 * 1024)

        _size_cache[id(target)] = {
            "timestamp": now,
            "size": db_size_mb
        }

        if target is db:
            _db_stats_cache["primary_size"] = db_size_mb
            _db_stats_cache["timestamp"] = now

        return db_size_mb

    except Exception as e:
        logger.error(f"Error Checking Database Size: {e}")
        return 0


async def pick_save_target():
    """First database with space below 407 MB."""
    for idx, (m, d) in enumerate(zip(ALL_MEDIA, ALL_DBS)):
        if idx == len(ALL_MEDIA) - 1:
            return m, idx

        if await check_db_size(d) < 407:
            return m, idx

    return Media, 0


async def delete_by_file_id(file_id):
    """Delete one file from whichever database holds it."""
    result = None

    for m in ALL_MEDIA:
        result = await m.collection.delete_one({"_id": file_id})

        if result.deleted_count:
            return result

    return result


async def delete_by_meta(file_name, file_size, mime_type):
    """Delete matching files from the first database containing them."""
    result = None

    for m in ALL_MEDIA:
        result = await m.collection.delete_many({
            "file_name": file_name,
            "file_size": file_size,
            "mime_type": mime_type,
        })

        if result.deleted_count:
            return result

    return result


async def save_file(media):
    """Save file with detailed logging."""
    file_id, file_ref = unpack_new_file_id(media.file_id)

    file_name = re.sub(
        r"[_\-\.#+$%^&*()!~`,;:\"'?/<>\[\]{}=|\\]",
        " ",
        str(media.file_name)
    )
    file_name = re.sub(r"\s+", " ", file_name).strip()

    saveMedia = Media
    target_db = "Primary"

    # Always check every configured database, even in single-DB mode.
    # This keeps manual indexing and auto-indexing idempotent.
    try:
        for m in ALL_MEDIA:
            if await m.count_documents({"file_id": file_id}, limit=1):
                logger.info(
                    f"[SKIP] '{file_name}' already exists in DB."
                )
                return False, 0

        if MULTIPLE_DB:
            saveMedia, _idx = await pick_save_target()
            if _idx > 0:
                target_db = f"DB #{_idx + 1}"
                logger.warning(
                    f"Switching to {target_db} due to size threshold."
                )
    except Exception as e:
        logger.error(
            "Error while checking configured databases before saving.",
            exc_info=e
        )
        return False, 3

    try:
        record = saveMedia(
            file_id=file_id,
            file_ref=file_ref,
            file_name=file_name,
            file_size=media.file_size,
            file_type=media.file_type,
            mime_type=media.mime_type,
            caption=(
                media.caption.html
                if media.caption and INDEX_CAPTION
                else None
            ),
        )

    except ValidationError as e:
        logger.exception(
            f"[VALIDATION ERROR] '{file_name}' -> {e}"
        )
        return False, 2

    try:
        await record.commit()

    except DuplicateKeyError:
        logger.info(
            f"[SKIP] DuplicateKey: '{file_name}' already exists in {target_db} DB."
        )
        return False, 0

    except Exception as e:
        logger.exception(
            f"[ERROR] Failed commit of '{file_name}' to {target_db} DB.",
            exc_info=e
        )
        return False, 3

    logger.info(
        f"[SUCCESS] '{file_name}' saved to {target_db} DB."
    )
    return True, 1


async def get_search_results(
    chat_id,
    query,
    file_type=None,
    max_results=None,
    offset=0,
    filter=False
):
    if chat_id is not None:
        settings = await get_settings(int(chat_id))

        if max_results is None:
            try:
                max_results = (
                    10 if settings.get("max_btn") else int(MAX_B_TN)
                )
            except KeyError:
                await save_group_settings(
                    int(chat_id), "max_btn", True
                )
                settings = await get_settings(int(chat_id))
                max_results = (
                    10 if settings.get("max_btn") else int(MAX_B_TN)
                )

    if isinstance(query, list):
        raw_pattern = "|".join(
            re.escape(q.strip()) for q in query if q.strip()
        )

        regex_list = (
            [re.compile(raw_pattern, re.IGNORECASE)]
            if raw_pattern else []
        )

        if USE_CAPTION_FILTER:
            filter_mongo = {
                "$or": (
                    [{"file_name": r} for r in regex_list]
                    + [{"caption": r} for r in regex_list]
                )
            }
        else:
            filter_mongo = {
                "$or": [{"file_name": r} for r in regex_list]
            }

    else:
        query = query.strip()

        if not query:
            return [], None, 0

        if " " in query:
            words = [
                re.escape(word) for word in query.split()
            ]
            raw_pattern = r".*".join(words)
        else:
            raw_pattern = re.escape(query)

        try:
            regex = re.compile(
                raw_pattern,
                flags=re.IGNORECASE
            )
        except re.error:
            return [], None, 0

        if USE_CAPTION_FILTER:
            filter_mongo = {
                "$or": [
                    {"file_name": regex},
                    {"caption": regex}
                ]
            }
        else:
            filter_mongo = {"file_name": regex}

    if file_type:
        filter_mongo["file_type"] = file_type

    if ULTRA_FAST_MODE:
        limit = max_results + 1

        find_tasks = [
            m.find(filter_mongo)
            .sort("$natural", -1)
            .skip(offset)
            .limit(limit)
            .to_list(length=limit)
            for m in ALL_MEDIA
        ]

        results = await asyncio.gather(*find_tasks)

        files = list(results[0])

        for _r in results[1:]:
            files.extend(_r)

        files = files[:limit]

        has_next_page = len(files) > max_results

        if has_next_page:
            files = files[:-1]

        next_offset = (
            offset + len(files) if has_next_page else ""
        )

        total_results = (
            offset + len(files) + (1 if has_next_page else 0)
        )

    else:
        count_tasks = [
            m.count_documents(filter_mongo)
            for m in ALL_MEDIA
        ]

        find_tasks = [
            m.find(filter_mongo)
            .sort("$natural", -1)
            .skip(offset)
            .limit(max_results)
            .to_list(length=max_results)
            for m in ALL_MEDIA
        ]

        count_results, find_results = await asyncio.gather(
            asyncio.gather(*count_tasks),
            asyncio.gather(*find_tasks)
        )

        total_results = sum(count_results)

        files = list(find_results[0])

        for _r in find_results[1:]:
            files.extend(_r)

        files = files[:max_results]

        next_offset = offset + len(files)

        if next_offset >= total_results:
            next_offset = ""

    return files, next_offset, total_results


async def get_title_suggestions(query, limit_per_db=5000, max_titles=40):
    """Return distinct movie/series titles matching a partial user query."""
    query = re.sub(r"\s+", " ", (query or "").strip())
    if not query:
        return []

    series_markers = re.compile(
        r"\b(?:S\s*\d{1,2}(?:\s*E\s*\d{1,3})?|Season\s*\d{1,2}|Episode\s*\d{1,3})\b",
        re.IGNORECASE,
    )
    cut_markers = re.compile(
        r"\b(?:S\s*\d{1,2}(?:\s*E\s*\d{1,3})?|Season\s*\d{1,2}|Episode\s*\d{1,3}|(?:19|20)\d{2}|360p|480p|540p|720p|1080p|1440p|2160p|4k|WEB[- ]?DL|WEBRip|BluRay|HDRip|HEVC)\b",
        re.IGNORECASE,
    )

    # Short input such as "Qn" should still bring up titles beginning with Q.
    short_query = len(query) <= 3
    search_patterns = [query]
    if short_query and len(query) > 1:
        search_patterns.append(query[0])

    title_map = {}
    for search_text in search_patterns:
        words = [re.escape(word) for word in search_text.split()]
        pattern = re.compile(r".*".join(words), re.IGNORECASE)
        for model in ALL_MEDIA:
            try:
                cursor = model.collection.find(
                    {"file_name": pattern}, {"file_name": 1}
                ).limit(limit_per_db)
                async for doc in cursor:
                    filename = str(doc.get("file_name") or "").strip()
                    if not filename:
                        continue
                    marker = cut_markers.search(filename)
                    title = filename[:marker.start()] if marker else re.sub(r"\.[A-Za-z0-9]{2,5}$", "", filename)
                    title = re.sub(r"[._()\[\]{}]+", " ", title)
                    title = re.sub(r"\s+", " ", title).strip(" -_.,")
                    if len(title) < 2:
                        continue

                    if short_query:
                        # Prefer the full typed prefix; the first-letter fallback
                        # is intentionally broad for small typos like Qn -> Queen.
                        if not title.casefold().startswith(search_text.casefold()):
                            continue
                    elif not pattern.search(title):
                        continue

                    key = title.casefold()
                    is_series = bool(series_markers.search(filename))
                    current = title_map.get(key)
                    if current is None:
                        title_map[key] = {
                            "title": title,
                            "kind": "Series" if is_series else "Movie",
                        }
                    elif is_series:
                        current["kind"] = "Series"
            except Exception:
                logger.exception("Could not build title suggestions from a database")
        if title_map:
            break

    values = sorted(title_map.values(), key=lambda item: item["title"].casefold())
    return values[:max_titles]


async def get_title_search_results(chat_id, title, max_results=None, offset=0):
    """Search only files whose filename starts with the selected title."""
    if chat_id is not None:
        settings = await get_settings(int(chat_id))
        if max_results is None:
            max_results = 10 if settings.get("max_btn") else int(MAX_B_TN)
    if max_results is None:
        max_results = int(MAX_B_TN)

    escaped = re.escape(re.sub(r"\s+", " ", title.strip()))
    exact_title = re.compile(r"^" + escaped + r"(?:\s|$|\(|\[|\.)", re.IGNORECASE)
    filter_mongo = {"file_name": exact_title}

    count_tasks = [model.count_documents(filter_mongo) for model in ALL_MEDIA]
    find_tasks = [
        model.find(filter_mongo).sort("$natural", -1).skip(offset)
        .limit(max_results + 1).to_list(length=max_results + 1)
        for model in ALL_MEDIA
    ]
    counts, results = await asyncio.gather(
        asyncio.gather(*count_tasks), asyncio.gather(*find_tasks)
    )
    total = sum(counts)
    files = []
    for result in results:
        files.extend(result)
    files = files[:max_results + 1]
    has_next = len(files) > max_results
    if has_next:
        files = files[:max_results]
    next_offset = offset + len(files) if has_next else ""
    return files, next_offset, total


async def get_bad_files(query, file_type=None):
    query = query.strip()

    if not query:
        raw_pattern = "."
    elif " " not in query:
        raw_pattern = (
            r"(\b|[\.\+\-_])" + query
            + r"(\b|[\.\+\-_])"
        )
    else:
        raw_pattern = query.replace(
            " ",
            r".*[\s\.\+\-_()]"
        )

    try:
        regex = re.compile(
            raw_pattern,
            flags=re.IGNORECASE
        )
    except re.error:
        return [], 0

    if USE_CAPTION_FILTER:
        filter_mongo = {
            "$or": [
                {"file_name": regex},
                {"caption": regex}
            ]
        }
    else:
        filter_mongo = {"file_name": regex}

    if file_type:
        filter_mongo["file_type"] = file_type

    files = []

    for m in ALL_MEDIA:
        cursor = m.find(filter_mongo).sort("$natural", -1)

        files.extend(
            await cursor.to_list(
                length=await m.count_documents(filter_mongo)
            )
        )

    total_results = len(files)

    return files, total_results


async def get_file_details(query):
    filter_mongo = {"file_id": query}

    tasks = [
        m.find(filter_mongo).to_list(length=1)
        for m in ALL_MEDIA
    ]

    results = await asyncio.gather(*tasks)

    for filedetails in results:
        if filedetails:
            return filedetails

    return []


def encode_file_id(s: bytes) -> str:
    r = b""
    n = 0

    for i in s + bytes([22]) + bytes([4]):
        if i == 0:
            n += 1
        else:
            if n:
                r += b"\x00" + bytes([n])
                n = 0

            r += bytes([i])

    return base64.urlsafe_b64encode(r).decode().rstrip("=")


def encode_file_ref(file_ref: bytes) -> str:
    return base64.urlsafe_b64encode(file_ref).decode().rstrip("=")


def unpack_new_file_id(new_file_id):
    """Return file_id, file_ref."""
    decoded = FileId.decode(new_file_id)

    file_id = encode_file_id(
        pack(
            "<iiqq",
            int(decoded.file_type),
            decoded.dc_id,
            decoded.media_id,
            decoded.access_hash,
        )
    )

    file_ref = encode_file_ref(decoded.file_reference)

    return file_id, file_ref


async def dreamxbotz_fetch_media(limit: int) -> List[dict]:
    try:
        if MULTIPLE_DB:
            target_media, _idx = await pick_save_target()

            cursor = (
                target_media.find()
                .sort("$natural", -1)
                .limit(limit)
            )

            return await cursor.to_list(length=limit)

        cursor = (
            Media.find()
            .sort("$natural", -1)
            .limit(limit)
        )

        files = await cursor.to_list(length=limit)

        return files

    except Exception as e:
        logger.error(
            f"Error in dreamxbotz_fetch_media: {e}"
        )
        return []


async def dreamxbotz_clean_title(
    filename: str,
    is_series: bool = False
) -> str:
    try:
        year_match = re.search(
            r"^(.*?(\d{4}|\(\d{4}\)))",
            filename,
            re.IGNORECASE
        )

        if year_match:
            title = year_match.group(1).replace("(", "").replace(")", "")

            return (
                re.sub(
                    r"(?:@[^ \n\r\t.,:;!?()\[\]{}<>\\\/\"'=_%]+|[._\-\[\]@()]+)",
                    " ",
                    title,
                )
                .strip()
                .title()
            )

        if is_series:
            season_match = re.search(
                r"(.*?)(?:S(\d{1,2})|Season\s*(\d+)|Season(\d+))(?:\s*Combined)?",
                filename,
                re.IGNORECASE
            )

            if season_match:
                title = season_match.group(1).strip()

                season = (
                    season_match.group(2)
                    or season_match.group(3)
                    or season_match.group(4)
                )

                title = (
                    re.sub(
                        r"(?:@[^ \n\r\t.,:;!?()\[\]{}<>\\\/\"'=_%]+|[._\-\[\]@()]+)",
                        " ",
                        title,
                    )
                    .strip()
                    .title()
                )

                return f"{title} S{int(season):02}"

        title = filename

        return (
            re.sub(
                r"(?:@[^ \n\r\t.,:;!?()\[\]{}<>\\\/\"'=_%]+|[._\-\[\]@()]+)",
                " ",
                title
            )
            .strip()
            .title()
        )

    except Exception as e:
        logger.error(f"Error in truncate_title: {e}")
        return filename


async def dreamxbotz_get_movies(limit: int = 20) -> List[str]:
    try:
        cursor = await dreamxbotz_fetch_media(limit * 2)

        results = set()

        pattern = (
            r"(?:s\d{1,2}|season\s*\d+|season\d+)"
            r"(?:\s*combined)?"
            r"(?:e\d{1,2}|episode\s*\d+)?\b"
        )

        for file in cursor:
            file_name = getattr(file, "file_name", "")

            if not re.search(pattern, file_name, re.IGNORECASE):
                title = await dreamxbotz_clean_title(file_name)
                results.add(title)

            if len(results) >= limit:
                break

        return sorted(list(results))[:limit]

    except Exception as e:
        logger.error(f"Error in dreamxbotz_get_movies: {e}")
        return []


async def dreamxbotz_get_series(limit: int = 30) -> Dict[str, List[int]]:
    try:
        cursor = await dreamxbotz_fetch_media(limit * 5)

        grouped = defaultdict(list)

        pattern = (
            r"(.*?)(?:S(\d{1,2})|Season\s*(\d+)|Season(\d+))"
            r"(?:\s*Combined)?"
            r"(?:E(\d{1,2})|Episode\s*(\d+))?\b"
        )

        for file in cursor:
            file_name = getattr(file, "file_name", "")

            match = re.search(pattern, file_name, re.IGNORECASE)

            if match:
                title = await dreamxbotz_clean_title(
                    match.group(1),
                    is_series=True
                )

                season = int(
                    match.group(2)
                    or match.group(3)
                    or match.group(4)
                )

                grouped[title].append(season)

        return {
            title: sorted(set(seasons))[:10]
            for title, seasons in grouped.items()
            if seasons
        }

    except Exception as e:
        logger.error(f"Error in dreamxbotz_get_series: {e}")
        return []


# =========================================================
# DATABASE HEALTH CHECK
# Connection + Write + Read + Delete
# =========================================================

async def check_all_databases():
    logger.info("========== DATABASE HEALTH CHECK START ==========")

    passed = 0
    failed = 0

    logger.info(f"CONFIGURED DATABASES: {len(ALL_DBS)}")

    for index, database in enumerate(ALL_DBS, start=1):
        collection = database["_temporary_connection_test"]
        test_id = "health_" + uuid4().hex

        try:
            # 1. Connection test
            await database.command("ping")
            logger.info(f"[DB {index}] CONNECTION: PASS")

            # 2. Write test
            await collection.insert_one({
                "_id": test_id,
                "test": "temporary_health_check",
                "created_at": datetime.utcnow()
            })
            logger.info(f"[DB {index}] WRITE: PASS")

            # 3. Read test
            result = await collection.find_one({"_id": test_id})

            if not result:
                raise Exception("Read test failed")

            logger.info(f"[DB {index}] READ: PASS")

            # 4. Delete test
            deleted = await collection.delete_one({"_id": test_id})

            if deleted.deleted_count != 1:
                raise Exception("Delete test failed")

            logger.info(f"[DB {index}] DELETE: PASS")

            passed += 1
            logger.info(f"[DB {index}] FINAL RESULT: PASS")

        except Exception as e:
            failed += 1

            logger.error(
                f"[DB {index}] FINAL RESULT: FAIL - {e}",
                exc_info=True
            )

            # Cleanup only our temporary test record
            try:
                await collection.delete_one({"_id": test_id})
            except Exception:
                logger.exception(
                    f"[DB {index}] CLEANUP FAILED"
                )

    logger.info("========== DATABASE HEALTH CHECK SUMMARY ==========")
    logger.info(f"TOTAL DATABASES: {len(ALL_DBS)}")
    logger.info(f"PASSED: {passed}")
    logger.info(f"FAILED: {failed}")
    logger.info("========== DATABASE HEALTH CHECK END ==========")
