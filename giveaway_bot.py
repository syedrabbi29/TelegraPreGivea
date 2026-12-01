import asyncio
import html
import json
import os
import random
import re
import signal
import time
import traceback
from collections import Counter
from datetime import datetime, timedelta, timezone

import firebase_admin
from firebase_admin import credentials, db
from telethon import TelegramClient, errors, events, utils
from telethon.sessions import StringSession
from telethon.tl.functions.channels import (GetChannelsRequest, GetMessagesRequest,
                                            JoinChannelRequest, LeaveChannelRequest)
from telethon.tl.functions.payments import GetGiveawayInfoRequest
from telethon.tl.types import (Channel, InputMessageID, InputPeerChannel,
                               InputPeerChannelFromMessage, MessageMediaGiveaway,
                               PeerChannel)

DEFAULT_CHANNELS = ("FreeTGstarsGiveaway,giveawayads,FreeTelegramPremiumGiveawaysHub,"
                    "StarsGiveawayHub,starsgiftmm")
MY_COUNTRY = "BD"
BD = timezone(timedelta(hours=6))

CHANNEL_DELAY = (10, 30)           # দুই চ্যানেল join এর মাঝে (সেকেন্ড)
GAP_FREE = (5 * 60, 10 * 60)       # দুই giveaway এর মাঝে
GAP_BUSY = (3 * 60, 5 * 60)        # চাপের সময়
LIMIT_NORMAL, LIMIT_PREMIUM = 480, 980
SCAN_EVERY = 30 * 60
LEAVE_AFTER_END = 24 * 3600
RETRY_AFTER = 10 * 60              # আটকে গেলে একই giveaway আবার চেষ্টার আগে
KEEP_WON = 7 * 24 * 3600
STAGGER_MAX = 4 * 60               # আইডিগুলোর join শুরুর এলোমেলো দেরি
SHARED_KEEP = 3 * 24 * 3600
LIST_MAX = 20

SECTIONS = ("giveaways", "channels", "last_ids", "stats", "meta")
FATAL = (errors.AuthKeyUnregisteredError, errors.AuthKeyDuplicatedError,
         errors.SessionRevokedError, errors.SessionExpiredError,
         errors.UserDeactivatedError, errors.UserDeactivatedBanError)
ICONS = {"pending": "⏳", "joined": "✅", "failed": "❌", "skipped": "⏭",
         "missed": "⚠️", "won": "🏆", "lost": "✅", "cancelled": "🚫", "unknown": "❔"}

accounts = []
tasks = {}
shared = {}
shared_root = None
config_root = None
config = {"sessions": {}, "removed": {}}
settings = {"api_id": 0, "api_hash": "", "channels": []}


def now():
    return int(time.time())


def fmt(ts):
    return datetime.fromtimestamp(ts, BD).strftime("%d-%m-%Y %I:%M %p")


def today():
    return datetime.fromtimestamp(now(), BD).strftime("%Y-%m-%d")


def ck(channel_id):
    return f"c{channel_id}"


def prize_text(g):
    parts = []
    if g.stars:
        parts.append(f"{g.stars} Stars")
    if g.months:
        parts.append(f"{g.months} মাস Premium")
    if g.prize_description:
        parts.append(g.prize_description)
    return ", ".join(parts) or "অজানা"


def stagger(until):
    window = max(0, min(STAGGER_MAX, (until - now()) // 5))
    return now() + int(random.uniform(0, window))


def order(name):
    return int(re.sub(r"\D", "", name) or 0)


def norm(name):
    name = name.strip().lower()
    return f"session{name}" if name.isdigit() else name


def find(name):
    name = norm(name)
    return next((a for a in accounts if a.name == name), None)


def next_name():
    used = [int(m.group(1))
            for n in (*(a.name for a in accounts), *config["sessions"], *config["removed"])
            if (m := re.fullmatch(r"session(\d+)", n))]
    return f"session{max(used, default=0) + 1}"


def env_sessions():
    sessions = {int(m.group(1)): v.strip() for k, v in os.environ.items()
                if (m := re.fullmatch(r"SESSION(\d+)", k)) and v.strip()}
    if 1 not in sessions and os.environ.get("SESSION_STRING", "").strip():
        sessions[1] = os.environ["SESSION_STRING"].strip()
    return [(f"session{n}", sessions[n]) for n in sorted(sessions)]


def build_specs():
    found, names, seen = [], set(), set()
    for name, session in env_sessions() + list(config["sessions"].items()):
        if name in config["removed"] or name in names or session in seen:
            continue
        found.append((name, session))
        names.add(name)
        seen.add(session)
    return sorted(found, key=lambda x: order(x[0]))


async def fb_set(ref, value):
    try:
        await asyncio.to_thread(ref.set, value)
    except Exception as e:
        print("Firebase সেইভ হয়নি:", type(e).__name__, e)


async def fb_delete(ref):
    try:
        await asyncio.to_thread(ref.delete)
    except Exception as e:
        print("Firebase থেকে মুছতে পারেনি:", type(e).__name__, e)


async def publish(key, entry):
    shared[key] = entry
    await fb_set(shared_root.child(key), entry)


async def share(acc, key, r, skip=False):
    """সবার জন্য সাধারণ তালিকায় রাখে; নতুন হলে True ফেরত দেয়"""
    if key in shared:
        return False
    entry = {name: r[name] for name in ("source", "msg_id", "found_in", "until", "prize",
                                         "winners", "channels", "names", "priority")}
    entry.update(by=acc.name, skip=skip, at=now())
    await publish(key, entry)
    return True


async def prune_shared():
    for key, s in list(shared.items()):
        if s.get("until", 0) < now() - SHARED_KEEP:
            shared.pop(key, None)
            await fb_delete(shared_root.child(key))


async def deliver(target, text, pin):
    for _ in range(3):
        try:
            message = await target.client.send_message("me", text, parse_mode="html",
                                                       link_preview=False)
            if pin:
                await target.client.pin_message("me", message, notify=False)
            return True
        except errors.FloodWaitError as e:
            if e.seconds > 120:
                return False
            await asyncio.sleep(e.seconds + 5)
        except Exception as e:
            print(f"[{target.name}] মেসেজ পাঠানো যায়নি:", type(e).__name__, e)
            return False
    return False


async def post_notice(acc, text, pin=False):
    """প্রতি আইডির মেসেজ তার নিজের Saved Messages এ যায়; acc না থাকলে বা নষ্ট হলে সব চালু আইডিতে"""
    if acc is not None and not acc.dead:
        await deliver(acc, text, pin)
        return
    for target in [a for a in accounts if not a.dead]:
        await deliver(target, text, pin)


async def reply(event, text):
    while text:
        if len(text) <= 3800:
            chunk, text = text, ""
        else:
            cut = text.rfind("\n", 0, 3800)
            cut = cut if cut > 0 else 3800
            chunk, text = text[:cut], text[cut:].lstrip("\n")
        await event.respond(chunk, parse_mode="html", link_preview=False)


class Account:
    def __init__(self, name, session, api_id, api_hash):
        self.name = name
        self.session = session
        self.client = TelegramClient(StringSession(session), api_id, api_hash,
                                     flood_sleep_threshold=0)
        self.root = db.reference(f"giveaway_bot/accounts/{name}")
        self.state = {section: {} for section in SECTIONS}
        self.main_ids = set()
        self.member_ids = set()
        self.me_info = {"premium": False, "channel_count": 0}
        self.dead = False
        self.my_id = 0
        self.display = ""
        self.scanned_at = None

    @property
    def paused(self):
        return bool(self.state["meta"].get("paused"))

    async def load(self, migrate):
        stored = await asyncio.to_thread(self.root.get) or {}
        if not stored and migrate:
            for section in SECTIONS:
                stored[section] = await asyncio.to_thread(
                    db.reference(f"giveaway_bot/{section}").get) or {}
            if any(stored.values()):
                await asyncio.to_thread(self.root.set, stored)
        for section in SECTIONS:
            self.state[section].update(stored.get(section) or {})
        for r in self.state["giveaways"].values():
            r.setdefault("channels", [])
            r.setdefault("note", "")

    async def connect(self):
        try:
            await self.client.connect()
            if not await self.client.is_user_authorized():
                return False
            me = await self.client.get_me()
            self.my_id = me.id
            self.display = me.first_name or ""
            return True
        except Exception as e:
            print(f"[{self.name}] চালু করা যায়নি:", type(e).__name__, e)
            return False

    def limit(self):
        return LIMIT_PREMIUM if self.me_info["premium"] else LIMIT_NORMAL

    async def save(self, section, key, value):
        self.state[section][key] = value
        await fb_set(self.root.child(section).child(key), value)

    async def bump(self, name):
        day = dict(self.state["stats"].get(today(), {}))
        day[name] = day.get(name, 0) + 1
        await self.save("stats", today(), day)

    async def notify(self, text, pin=False):
        await post_notice(self, text, pin)

    async def flood(self, seconds):
        until = now() + seconds + 10
        if until > self.state["meta"].get("flood_until", 0):
            await self.save("meta", "flood_until", until)
            await self.notify(f"⏸ Telegram limit দিয়েছে।\n{fmt(until)} পর্যন্ত join/leave বন্ধ থাকবে।")

    def blocked(self):
        return now() < self.state["meta"].get("flood_until", 0)

    def counts(self):
        c = Counter(r["status"] for r in self.state["giveaways"].values())
        c["participated"] = sum(c[s] for s in ("joined", "won", "lost", "cancelled", "unknown"))
        c["ended"] = sum(c[s] for s in ("won", "lost", "cancelled"))
        return c

    def problems(self):
        out = []
        if not self.client.is_connected():
            out.append("সংযোগ নেই")
        until = self.state["meta"].get("flood_until", 0)
        if until > now():
            out.append(f"flood, {fmt(until)} পর্যন্ত বন্ধ")
        if self.scanned_at and now() - self.scanned_at > SCAN_EVERY * 2 + 900:
            out.append("অনেকক্ষণ স্ক্যান হয়নি")
        if self.me_info["channel_count"] >= self.limit():
            out.append("চ্যানেল সীমা ভরা")
        return out

    def link_of(self, channel_id, names=None):
        c = self.state["channels"].get(ck(channel_id)) or (names or {}).get(ck(channel_id)) or {}
        title = html.escape(c.get("title") or str(channel_id))
        if c.get("username"):
            return f'<a href="https://t.me/{c["username"]}">{title}</a>'
        return f"{title} (private)"

    def post_link(self, r):
        """giveaway এর আসল পোস্টের লিংক"""
        source, msg_id = r["source"], r["msg_id"]
        c = self.state["channels"].get(ck(source)) or (r.get("names") or {}).get(ck(source)) or {}
        if c.get("username"):
            return f"https://t.me/{c['username']}/{msg_id}"
        return f"https://t.me/c/{source}/{msg_id}"

    def title_of(self, channel_id, r):
        c = (self.state["channels"].get(ck(channel_id))
             or (r.get("names") or {}).get(ck(channel_id)) or {})
        return c.get("title") or str(channel_id)

    def mark_member(self, chat):
        if chat.left:
            self.member_ids.discard(chat.id)
        else:
            self.member_ids.add(chat.id)

    async def remember(self, chat, via=None):
        """চ্যানেলের তথ্য সেইভ (restart এর পরেও লাগে)"""
        key = ck(chat.id)
        record = dict(self.state["channels"].get(key, {}))
        new = {"id": chat.id, "title": chat.title}
        if getattr(chat, "min", False):
            # min তথ্যের access_hash/username ভরসাযোগ্য না, ভালো তথ্যের উপর লেখা যাবে না
            new["access_hash"] = record.get("access_hash", "0")
            new["username"] = record.get("username", "")
            if via:
                new["via"] = list(via)
        else:
            new["username"] = chat.username or ""
            new["access_hash"] = str(chat.access_hash or record.get("access_hash", 0))
        if any(record.get(k) != v for k, v in new.items()):
            record.update(new)
            await self.save("channels", key, record)

    def usable(self, channel_id):
        c = self.state["channels"].get(ck(channel_id))
        return bool(c) and (c.get("access_hash", "0") != "0" or bool(c.get("via")))

    def input_peer(self, channel_id):
        c = self.state["channels"][ck(channel_id)]
        if c.get("access_hash", "0") == "0" and c.get("via"):
            source_id, msg_id = c["via"]
            return InputPeerChannelFromMessage(self.input_peer(source_id), msg_id, channel_id)
        return InputPeerChannel(channel_id, int(c["access_hash"]))

    async def resolve(self, channel_id, names=None):
        """চ্যানেলটা এই আইডি দিয়ে ব্যবহারযোগ্য করে; না পারলে False"""
        if self.usable(channel_id):
            return True
        record = self.state["channels"].get(ck(channel_id)) or {}
        username = record.get("username") or ((names or {}).get(ck(channel_id)) or {}).get("username")
        if not username:
            return False
        try:
            chat = await self.client.get_entity(username)
        except (errors.FloodWaitError, *FATAL):
            raise
        except Exception as e:
            print(f"[{self.name}] চ্যানেল খোঁজা যায়নি:", username, type(e).__name__)
            return False
        if not isinstance(chat, Channel) or chat.id != channel_id:
            return False
        await self.remember(chat)
        self.mark_member(chat)
        return True

    async def full_chat(self, chat):
        """min চ্যানেলের পুরো তথ্য আনার চেষ্টা"""
        record = self.state["channels"].get(ck(chat.id), {})
        try:
            if record.get("access_hash", "0") != "0":
                result = await self.client(GetChannelsRequest([self.input_peer(chat.id)]))
                return result.chats[0]
            username = chat.username or record.get("username")
            if username:
                found = await self.client.get_entity(username)
                if found.id == chat.id:
                    return found
        except (errors.FloodWaitError, *FATAL):
            raise
        except Exception as e:
            print(f"[{self.name}] চ্যানেলের পুরো তথ্য পাওয়া যায়নি:", chat.id, type(e).__name__)
        return chat

    async def fetch_post(self, channel_id, msg_id):
        """পোস্ট আর তার সাথের চ্যানেলগুলোর তথ্য আনে"""
        result = await self.client(GetMessagesRequest(self.input_peer(channel_id),
                                                      [InputMessageID(msg_id)]))
        chats = {c.id: c for c in result.chats if isinstance(c, Channel)}
        for chat_id, chat in list(chats.items()):
            if getattr(chat, "min", False):
                chat = chats[chat_id] = await self.full_chat(chat)
            await self.remember(chat, via=(channel_id, msg_id))
            if not getattr(chat, "min", False):
                self.mark_member(chat)
        message = result.messages[0] if result.messages else None
        return message, chats

    async def detect(self, message, chat, live=False):
        g = getattr(message, "media", None)
        if not isinstance(g, MessageMediaGiveaway):
            return
        until = int(g.until_date.timestamp())
        if until <= now():
            return

        source_id, msg_id = chat.id, message.id
        fwd = message.fwd_from
        if fwd and isinstance(fwd.from_id, PeerChannel) and fwd.channel_post:
            source_id, msg_id = fwd.from_id.channel_id, fwd.channel_post
        key = f"g{source_id}_{msg_id}"
        if key in self.state["giveaways"]:
            return

        await self.remember(chat)
        await self.fetch_post(chat.id, message.id)
        if key in self.state["giveaways"]:  # অপেক্ষার ফাঁকে অন্য জায়গা থেকে যোগ হতে পারে
            return

        names = {}
        for i in set(g.channels) | {source_id, chat.id}:
            c = self.state["channels"].get(ck(i))
            if c:
                names[ck(i)] = {"title": c.get("title", ""), "username": c.get("username", "")}

        record = {
            "source": source_id, "msg_id": msg_id, "seen_in": chat.id, "seen_msg": message.id,
            "found_in": chat.id, "until": until, "prize": prize_text(g), "winners": g.quantity,
            "channels": list(g.channels), "names": names,
            "priority": bool(live and chat.id in self.main_ids),
            "status": "pending", "found": now(), "note": "", "not_before": stagger(until),
        }
        if g.countries_iso2 and MY_COUNTRY not in g.countries_iso2:
            record["status"] = "skipped"
            await self.save("giveaways", key, record)
            await share(self, key, record, skip=True)
            await self.notify(self.report(record, "❌ join করা হয়নি: বাংলাদেশের জন্য না"))
            return
        if self.paused:
            await share(self, key, record)   # বন্ধ থাকলেও বাকি আইডি যেন পায়
            return
        await self.save("giveaways", key, record)
        await share(self, key, record)
        print(f"[{self.name}] নতুন giveaway:", key, record["prize"])

    async def adopt(self):
        """অন্য আইডির পাওয়া giveaway নিজের তালিকায় তুলে নেয়"""
        if self.paused:
            return
        for key, s in list(shared.items()):
            if key in self.state["giveaways"] or s.get("skip") or s["until"] <= now():
                continue
            record = {
                "source": s["source"], "msg_id": s["msg_id"], "seen_in": 0, "seen_msg": 0,
                "found_in": s["found_in"], "until": s["until"], "prize": s["prize"],
                "winners": s["winners"], "channels": list(s.get("channels", [])),
                "names": s.get("names", {}), "priority": bool(s.get("priority")),
                "status": "pending", "found": now(), "note": "", "borrowed": True,
                "not_before": stagger(s["until"]),
            }
            await self.save("giveaways", key, record)
            print(f"[{self.name}] অন্য আইডি থেকে নিলাম:", key, record["prize"])
        await prune_shared()

    def report(self, r, headline):
        names = r.get("names")
        channels = "\n".join(f"{n}. {self.link_of(i, names)}"
                             for n, i in enumerate(r["channels"], 1))
        found_in = r.get("found_in") or r["seen_in"]
        return (f"🎁 <b>{headline}</b>\n\n"
                f"পোস্ট পাওয়া গেছে: {self.link_of(found_in, names)}\n"
                f"Prize: {html.escape(r['prize'])}\n"
                f"Winner সংখ্যা: {r['winners']}\n"
                f"শেষ হবে: {fmt(r['until'])}\n"
                f"🔗 Giveaway লিংক: {self.post_link(r)}\n\n"
                f"চ্যানেল:\n{channels}")

    async def giveaway_info(self, r):
        options = [(r["source"], r["msg_id"])]
        if r.get("seen_in"):
            options.append((r["seen_in"], r["seen_msg"]))
        for channel_id, msg_id in options:
            try:
                if not await self.resolve(channel_id, r.get("names")):
                    continue
                return await self.client(
                    GetGiveawayInfoRequest(self.input_peer(channel_id), msg_id))
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                return None
            except FATAL:
                raise
            except Exception as e:
                print(f"[{self.name}] giveaway info পাওয়া যায়নি:", type(e).__name__)
        return None

    def pending(self):
        return [(k, r) for k, r in self.state["giveaways"].items() if r["status"] == "pending"]

    def count_needed(self, r):
        return sum(i not in self.member_ids for i in r["channels"])

    def pick(self):
        free = self.limit() - self.me_info["channel_count"]
        fits = []
        for k, r in self.pending():
            if r["until"] <= now() or r.get("retry_after", 0) > now() \
                    or r.get("not_before", 0) > now():
                continue
            needed = self.count_needed(r)
            if needed == 0 or needed <= free:
                fits.append((k, r))
        return min(fits, key=lambda x: (not x[1]["priority"], x[1]["until"]), default=None)

    def busy(self):
        """স্বাভাবিক গতিতে চললে কোনো giveaway মিস হবে কিনা"""
        t = now()
        for _, r in sorted(self.pending(), key=lambda x: x[1]["until"]):
            needed = self.count_needed(r)
            t += needed * 20
            if t >= r["until"]:
                return True
            if needed:                 # নতুন join না লাগলে বিরতিও নেই
                t += sum(GAP_FREE) // 2
        return False

    async def finish(self, key, r, status, headline):
        r.update(status=status, note=headline)
        await self.save("giveaways", key, r)
        if status in ("joined", "failed", "missed"):
            await self.bump("g_" + status)
        if status == "joined":
            await self.save("meta", "last_join", now())
        await self.notify(self.report(r, headline))

    async def postpone(self, key, r, note):
        """কিছুক্ষণ পরে আবার চেষ্টা; কারণ বদলালে তবেই সেইভ"""
        changed = r.get("note") != note
        r.update(note=note, retry_after=now() + RETRY_AFTER)
        if changed:
            await self.save("giveaways", key, r)

    async def join_giveaway(self, key, r):
        """True ফেরত দেয় যদি নতুন চ্যানেলে join করার চেষ্টা হয়"""
        if r.get("seen_in"):
            try:
                message, _ = await self.fetch_post(r["seen_in"], r["seen_msg"])
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                return False
            except FATAL:
                raise
            except Exception as e:
                print(f"[{self.name}] পোস্ট খোলা যায়নি, username দিয়ে চেষ্টা:", type(e).__name__)
            else:
                if not isinstance(getattr(message, "media", None), MessageMediaGiveaway):
                    await self.finish(key, r, "failed", "join হয়নি: পোস্টটা মুছে গেছে")
                    return False

        names = r.get("names")
        attempted, problems = False, []
        for channel_id in r["channels"]:
            if channel_id in self.member_ids:
                continue
            title = html.escape(self.title_of(channel_id, r))
            if self.me_info["channel_count"] >= self.limit():
                await self.postpone(key, r, "চ্যানেল সীমা ভরা")
                return attempted
            if attempted:
                await asyncio.sleep(random.uniform(*CHANNEL_DELAY))
            if self.blocked():
                return attempted
            try:
                if not await self.resolve(channel_id, names):
                    problems.append(f"{title}: private চ্যানেল, এই আইডি দিয়ে খোলা যায়নি")
                    continue
                attempted = True
                await self.client(JoinChannelRequest(self.input_peer(channel_id)))
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                return attempted          # pending থাকবে, পরে আবার চেষ্টা
            except errors.ChannelsTooMuchError:
                self.me_info["channel_count"] = max(self.me_info["channel_count"], self.limit())
                await self.postpone(key, r, "চ্যানেল সীমা ভরা")
                return attempted
            except errors.PeerFloodError:
                await self.flood(24 * 3600)
                return attempted
            except errors.InviteRequestSentError:
                problems.append(f"{title}: admin অনুমোদন লাগবে")
            except FATAL:
                raise
            except Exception as e:
                problems.append(f"{title}: {type(e).__name__}")
            else:
                self.me_info["channel_count"] += 1
                self.member_ids.add(channel_id)
                record = dict(self.state["channels"][ck(channel_id)])
                record.update(by_bot=True, joined_at=now())
                await self.save("channels", ck(channel_id), record)
                await self.bump("channels_joined")

        if problems:
            await self.finish(key, r, "failed", "join হয়নি\n" + "\n".join(problems))
            return attempted

        info = await self.giveaway_info(r)
        if getattr(info, "disallowed_country", None):
            await self.finish(key, r, "failed", "অংশগ্রহণ হয়নি: দেশ অনুমোদিত না")
        elif getattr(info, "joined_too_early_date", None):
            await self.finish(key, r, "failed", "অংশগ্রহণ হয়নি: শুধু নতুন subscriber দের জন্য")
        elif getattr(info, "admin_disallowed_chat_id", None):
            await self.finish(key, r, "failed", "অংশগ্রহণ হয়নি: আপনি সংশ্লিষ্ট চ্যানেলের admin")
        elif getattr(info, "participating", False):
            await self.finish(key, r, "joined", "join সফল ✅ অংশগ্রহণ নিশ্চিত")
        else:
            await self.finish(key, r, "joined",
                              "চ্যানেলে join হয়েছে ✅ (অংশগ্রহণ যাচাই করা যায়নি)")
        return attempted

    async def mark_missed(self):
        for key, r in self.pending():
            if r["until"] <= now():
                full = self.count_needed(r) > max(self.limit() - self.me_info["channel_count"], 0)
                reason = r["note"] or ("Telegram limit" if self.blocked() else
                                       "চ্যানেল সীমা ভরা" if full else "সময়মতো join করা যায়নি")
                await self.finish(key, r, "missed", f"মিস হয়েছে ❌ কারণ: {reason}")

    async def join_loop(self):
        await asyncio.sleep(random.uniform(5, 60))
        while True:
            try:
                await self.mark_missed()
            except FATAL:
                raise
            except Exception:
                traceback.print_exc()
            if (not self.paused and not self.blocked()
                    and now() >= self.state["meta"].get("next_join", 0)):
                chosen = self.pick()
                if chosen:
                    try:
                        attempted = await self.join_giveaway(*chosen)
                    except FATAL:
                        raise
                    except Exception as e:
                        traceback.print_exc()
                        await self.postpone(*chosen, f"সমস্যা: {type(e).__name__}")
                        attempted = True       # join হয়ে থাকতে পারে, তাই বিরতি
                    if attempted:
                        gap = random.randint(*(GAP_BUSY if self.busy() else GAP_FREE))
                        await self.save("meta", "next_join", now() + gap)
            await asyncio.sleep(15)

    async def check_results(self):
        for key, r in list(self.state["giveaways"].items()):
            if r["status"] != "joined" or r["until"] > now() or self.blocked():
                continue
            info = await self.giveaway_info(r)
            if info is not None and hasattr(info, "finish_date"):
                r["ended"] = now()
                await self.bump("ended")
                if getattr(info, "refunded", False):
                    await self.finish(key, r, "cancelled", "giveaway বাতিল হয়েছে")
                elif info.winner:
                    r["won_at"] = now()
                    await self.bump("won")
                    await self.win(key, r, info)
                else:
                    await self.bump("lost")
                    await self.finish(key, r, "lost", "শেষ হয়েছে: জিতিনি")
            elif now() - r["until"] > 7 * 24 * 3600:
                await self.finish(key, r, "unknown", "৭ দিনেও ফলাফল পাওয়া যায়নি, নিজে দেখে নিন")
            await asyncio.sleep(3)

    async def win(self, key, r, info):
        r.update(status="won", note="win")
        await self.save("giveaways", key, r)
        text = self.report(r, "🏆 আপনি WIN করেছেন!")
        if getattr(info, "stars_prize", None):
            text += f"\n\nপেয়েছেন: {info.stars_prize} Stars"
        if getattr(info, "gift_code_slug", None):
            text += f"\n\nGift link (নিজে activate করুন): https://t.me/giftcode/{info.gift_code_slug}"
        text += f"\n\nচ্যানেলগুলো {fmt(r['won_at'] + KEEP_WON)} পর্যন্ত রাখা হবে।"
        await self.notify(text, pin=True)
        if r.get("seen_in") and self.usable(r["seen_in"]):
            try:
                sent = await self.client.forward_messages(
                    "me", r["seen_msg"], self.input_peer(r["seen_in"]))
                await self.client.pin_message("me", sent, notify=False)
            except Exception as e:
                print(f"[{self.name}] পোস্ট forward/pin হয়নি:", type(e).__name__)

    def can_leave(self, channel_id):
        c = self.state["channels"].get(ck(channel_id), {})
        if channel_id in self.main_ids or not c.get("by_bot"):
            return False
        hold = c.get("joined_at", 0) + LEAVE_AFTER_END
        for r in self.state["giveaways"].values():
            if channel_id not in r["channels"] and channel_id != r["source"]:
                continue
            if r["status"] in ("pending", "joined"):
                return False
            keep = r["won_at"] + KEEP_WON if r.get("won_at") else r["until"] + LEAVE_AFTER_END
            hold = max(hold, keep)
        return now() >= hold

    async def leave_old(self):
        for c in list(self.state["channels"].values()):
            if self.blocked():
                return
            if not self.can_leave(c["id"]) or not self.usable(c["id"]):
                continue
            record = dict(c, by_bot=False)
            try:
                await self.client(LeaveChannelRequest(self.input_peer(c["id"])))
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                return
            except (errors.UserNotParticipantError, errors.ChannelPrivateError):
                self.member_ids.discard(c["id"])
                await self.save("channels", ck(c["id"]), record)   # আগেই বের হয়ে গেছেন
                continue
            except FATAL:
                raise
            except Exception as e:
                print(f"[{self.name}] leave হয়নি:", c["id"], type(e).__name__)
                continue
            self.me_info["channel_count"] -= 1
            self.member_ids.discard(c["id"])
            await self.save("channels", ck(c["id"]), record)
            await self.bump("left")
            await self.notify(f"🚪 Leave নেওয়া হয়েছে: {self.link_of(c['id'])}\nসময়: {fmt(now())}")
            await asyncio.sleep(random.uniform(30, 60))

    async def ensure_main(self, names):
        for name in names:
            try:
                chat = await self.client.get_entity(name)
                self.main_ids.add(chat.id)
                await self.remember(chat)
                if chat.left and not self.blocked():
                    await self.client(JoinChannelRequest(chat))
                    self.member_ids.add(chat.id)
                    await self.bump("channels_joined")
                    await self.notify(f"📌 মেইন চ্যানেলে join হয়েছে: {self.link_of(chat.id)}")
                    await asyncio.sleep(random.uniform(*CHANNEL_DELAY))
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                return
            except FATAL:
                raise
            except Exception as e:
                await self.notify(f"⚠️ মেইন চ্যানেল {html.escape(name)} এ সমস্যা: {type(e).__name__}")

    async def scan(self):
        """সব চ্যানেল-গ্রুপে আগের scan এর পরের নতুন পোস্ট দেখে"""
        self.me_info["premium"] = bool((await self.client.get_me()).premium)
        dialogs = [d async for d in self.client.iter_dialogs()
                   if isinstance(d.entity, Channel) and not d.entity.left]
        self.me_info["channel_count"] = len(dialogs)
        self.member_ids.clear()
        self.member_ids.update(d.entity.id for d in dialogs)
        for d in dialogs:
            chat, key = d.entity, ck(d.entity.id)
            record = self.state["channels"].get(key)
            if record and record.get("access_hash", "0") == "0":
                await self.remember(chat)
            last = self.state["last_ids"].get(key, 0)
            if not d.message or d.message.id <= last:
                continue
            try:
                async for message in self.client.iter_messages(
                        chat, min_id=last, limit=100 if last else 20):
                    await self.detect(message, chat)
                await self.save("last_ids", key, d.message.id)
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                await asyncio.sleep(e.seconds + 10)
            except FATAL:
                raise
            except Exception as e:
                print(f"[{self.name}] scan সমস্যা:", chat.id, type(e).__name__, e)
            await asyncio.sleep(2)
        self.scanned_at = now()
        print(f"[{self.name}] scan শেষ: {len(dialogs)} চ্যানেল-গ্রুপ, অপেক্ষায় {len(self.pending())}")

    async def daily_report(self):
        day = self.state["meta"].get("report_day")
        if day == today():
            return
        if day:
            s = self.state["stats"].get(day, {})
            waiting = sum(r["status"] == "joined" for r in self.state["giveaways"].values())
            await self.notify(
                f"📊 <b>দৈনিক রিপোর্ট: {day}</b>\n\n"
                f"নতুন চ্যানেল/গ্রুপে join: {s.get('channels_joined', 0)}\n"
                f"Giveaway তে join: {s.get('g_joined', 0)}\n"
                f"join ব্যর্থ: {s.get('g_failed', 0)}\n"
                f"মিস: {s.get('g_missed', 0)}\n"
                f"শেষ হয়েছে: {s.get('ended', 0)}\n"
                f"Win: {s.get('won', 0)}\n"
                f"জিতিনি: {s.get('lost', 0)}\n"
                f"Leave: {s.get('left', 0)}\n\n"
                f"অপেক্ষায় আছে: {len(self.pending())}\n"
                f"ফলাফলের অপেক্ষায়: {waiting}\n"
                f"মোট চ্যানেল/গ্রুপ: {self.me_info['channel_count']}/{self.limit()}")
        await self.save("meta", "report_day", today())

    async def every(self, seconds, job):
        while True:
            try:
                await job()
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
            except FATAL:
                raise
            except Exception as e:
                print(f"[{self.name}] {job.__name__} সমস্যা:", type(e).__name__, e)
            await asyncio.sleep(seconds)

    async def every_once(self, job):
        while True:
            try:
                return await job()
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)
                await asyncio.sleep(e.seconds + 10)

    async def delayed_scan(self, job):
        await asyncio.sleep(SCAN_EVERY)
        await self.every(SCAN_EVERY, job)

    async def watch(self):
        await self.client.disconnected
        raise ConnectionError(f"{self.name} এর সংযোগ বিচ্ছিন্ন হয়েছে")

    def from_main(self, event):
        return event.chat_id in {utils.get_peer_id(PeerChannel(i)) for i in self.main_ids}

    def in_saved(self, event):
        return event.chat_id == self.my_id and (event.raw_text or "").startswith("/")

    async def on_post(self, event):
        chat = await event.get_chat()
        if isinstance(chat, Channel):
            try:
                await self.detect(event.message, chat, live=True)
            except errors.FloodWaitError as e:
                await self.flood(e.seconds)

    async def on_command(self, event):
        try:
            await handle_command(self, event)
        except Exception as e:
            traceback.print_exc()
            try:
                await event.respond(f"⚠️ কমান্ডে সমস্যা: {type(e).__name__}")
            except Exception:
                pass

    async def work(self, names):
        self.client.add_event_handler(self.on_post, events.NewMessage(func=self.from_main))
        self.client.add_event_handler(
            self.on_command, events.NewMessage(outgoing=True, func=self.in_saved))
        await self.notify(f"🟢 Giveaway bot চালু হয়েছে\nআইডি: {self.name}\n"
                          f"কমান্ড দেখতে /command লিখুন")

        async def scan_job():
            await self.ensure_main(names)
            await self.scan()

        await self.every_once(scan_job)
        jobs = [
            self.join_loop(), self.every(600, self.check_results),
            self.every(600, self.leave_old), self.every(120, self.adopt),
            self.every(60, self.daily_report), self.delayed_scan(scan_job), self.watch()]
        running = [asyncio.create_task(c) for c in jobs]
        try:
            await asyncio.gather(*running)
        finally:
            for task in running:
                task.cancel()


async def safe_disconnect(acc):
    try:
        await acc.client.disconnect()
    except Exception:
        pass


async def run_account(acc, delay):
    await asyncio.sleep(delay)
    try:
        await acc.work(settings["channels"])
    except FATAL as e:
        acc.dead = True
        print(f"[{acc.name}] বন্ধ:", type(e).__name__)
        await post_notice(None, f"⛔ {acc.name} বন্ধ হয়ে গেছে ({type(e).__name__})\n"
                                f"নতুন session দিয়ে /SessionAdd করুন।")


async def start_account(name, session, delay=0.0, migrate=False):
    acc = Account(name, session, settings["api_id"], settings["api_hash"])
    await acc.load(migrate)
    if not await acc.connect():
        await safe_disconnect(acc)
        return None, "session কাজ করছে না (ভুল, বাতিল বা সংযোগ সমস্যা)"
    twin = next((a for a in accounts if a.my_id == acc.my_id), None)
    if twin:
        await safe_disconnect(acc)
        return None, f"এই অ্যাকাউন্ট আগে থেকেই চালু আছে ({twin.name})"
    accounts.append(acc)
    tasks[name] = asyncio.create_task(run_account(acc, delay))
    return acc, ""


async def stop_account(name):
    task = tasks.pop(name, None)
    acc = find(name)
    if task:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    if acc:
        accounts.remove(acc)
        await safe_disconnect(acc)


COMMAND_HELP = (
    "📋 <b>কমান্ড তালিকা</b>\n\n"
    "/status — সব আইডির অবস্থা, join, win, অপেক্ষায় কত\n"
    "/list — এখন চলমান giveaway\n"
    "/pause session2 — ওই আইডির নতুন join বন্ধ\n"
    "/resume session2 — আবার চালু\n"
    "/SessionAdd session_string — নতুন আইডি যোগ\n"
    "/SessionAdd নাম session_string — নাম দিয়ে যোগ\n"
    "/SessionRemove session2 — আইডি সরানো\n"
    "/command — এই তালিকা")


async def cmd_help(acc, event, args):
    await reply(event, COMMAND_HELP)


async def cmd_status(acc, event, args):
    live = [a for a in accounts if not a.dead]
    running = [a for a in live if not a.paused]
    paused = [a for a in live if a.paused]
    dead = [a for a in accounts if a.dead]
    total, day = Counter(), Counter()
    for a in accounts:
        total.update(a.counts())
        day.update(a.state["stats"].get(today(), {}))
    issues = [f"{a.name}: {p}" for a in live for p in a.problems()]
    issues += [f"{a.name}: session নষ্ট বা ban" for a in dead]
    lines = [
        f"📊 <b>Status</b> · {fmt(now())}", "",
        f"আইডি: মোট {len(accounts)} · 🟢 চালু {len(running)} · ⏸ বন্ধ {len(paused)}"
        f" · ⛔ নষ্ট {len(dead)}",
        "সব ঠিক আছে ✅" if not issues else "⚠️ " + "; ".join(issues), "",
        "<b>সব আইডি মিলিয়ে</b>",
        f"Join হয়েছে: {total['participated']}",
        f"শেষ হয়েছে: {total['ended']} (🏆 Win {total['won']} · জিতিনি {total['lost']}"
        f" · বাতিল {total['cancelled']})",
        f"ফলাফলের অপেক্ষায়: {total['joined']}",
        f"join এর অপেক্ষায়: {total['pending']}",
        f"ব্যর্থ {total['failed']} · মিস {total['missed']} · বাদ {total['skipped']}",
        f"আজ: join {day['g_joined']} · win {day['won']}"]
    for a in accounts:
        c, d = a.counts(), a.state["stats"].get(today(), {})
        problems = a.problems()
        if a.dead:
            icon, state = "⛔", "session নষ্ট বা ban"
        elif a.paused:
            icon, state = "⏸", "বন্ধ রাখা হয়েছে"
        elif problems:
            icon, state = "⚠️", "; ".join(problems)
        else:
            icon, state = "🟢", "ঠিক আছে"
        scan = fmt(a.scanned_at) if a.scanned_at else "প্রথম স্ক্যান চলছে"
        last = a.state["meta"].get("last_join")
        lines += [
            "", f"{icon} <b>{a.name}</b> {html.escape(a.display)}",
            f"অবস্থা: {state}",
            f"স্ক্যান: {scan} · চ্যানেল {a.me_info['channel_count']}/{a.limit()}",
            f"Join {c['participated']} · শেষ {c['ended']} · Win {c['won']} · জিতিনি {c['lost']}",
            f"অপেক্ষায়: join {c['pending']} · ফলাফল {c['joined']}",
            f"আজ: join {d.get('g_joined', 0)} · win {d.get('won', 0)}",
            f"শেষ join: {fmt(last) if last else '—'}"]
    await reply(event, "\n".join(lines))


async def cmd_list(acc, event, args):
    rows = {}
    for a in accounts:
        for key, r in a.state["giveaways"].items():
            if r["until"] > now():
                row = rows.setdefault(key, {"r": r, "by": {}, "acc": a})
                row["by"][a.name] = r["status"]
    waiting = sum(1 for a in accounts for r in a.state["giveaways"].values()
                  if r["status"] == "joined" and r["until"] <= now())
    items = sorted(rows.values(), key=lambda x: x["r"]["until"])
    if not items:
        lines = ["এখন কোনো চলমান giveaway নেই"]
    else:
        lines = [f"🎁 <b>চলমান giveaway: {len(items)}টা</b>", ""]
        for n, row in enumerate(items[:LIST_MAX], 1):
            r = row["r"]
            states = " · ".join(f"{a.name} {ICONS.get(row['by'].get(a.name), '—')}"
                                for a in accounts)
            lines += [f"{n}. <b>{html.escape(r['prize'])}</b> · Winner {r['winners']}",
                      f"   শেষ: {fmt(r['until'])}", f"   {states}",
                      f"   🔗 {row['acc'].post_link(r)}"]
        if len(items) > LIST_MAX:
            lines.append(f"…আরও {len(items) - LIST_MAX}টা")
        lines += ["", "⏳ অপেক্ষায় · ✅ join হয়েছে · ❌ ব্যর্থ · ⏭ বাদ · — এই আইডিতে নেই"]
    lines += ["", f"শেষ হয়েছে, ফলাফলের অপেক্ষায়: {waiting}"]
    await reply(event, "\n".join(lines))


async def toggle(event, args, pause):
    word = "/pause" if pause else "/resume"
    if not args:
        await reply(event, f"কোন আইডি? উদাহরণ: {word} session2\n"
                           f"আইডি: {', '.join(a.name for a in accounts)}")
        return
    lines = []
    for arg in args:
        target = find(arg)
        if target is None:
            lines.append(f"❌ {html.escape(arg)}: এই নামে আইডি নেই")
        elif target.dead:
            lines.append(f"⛔ {target.name}: session নষ্ট, আগে নতুন session দিন")
        elif target.paused == pause:
            lines.append(f"ℹ️ {target.name}: আগে থেকেই {'বন্ধ' if pause else 'চালু'} আছে")
        else:
            await target.save("meta", "paused", pause)
            lines.append(f"⏸ {target.name} বন্ধ করা হয়েছে, নতুন giveaway তে join করবে না"
                         if pause else f"▶️ {target.name} আবার চালু হয়েছে")
    await reply(event, "\n".join(lines))


async def cmd_pause(acc, event, args):
    await toggle(event, args, True)


async def cmd_resume(acc, event, args):
    await toggle(event, args, False)


async def cmd_session_add(acc, event, args):
    try:
        await event.delete()
        note = ""
    except Exception:
        note = "\n⚠️ session string এর মেসেজটা নিজে মুছে দিন।"
    if len(args) not in (1, 2):
        await reply(event, "ব্যবহার: /SessionAdd session_string\n"
                           "নাম দিতে: /SessionAdd নাম session_string" + note)
        return
    session = args[-1]
    name = norm(args[0]) if len(args) == 2 else next_name()
    if not re.fullmatch(r"[A-Za-z0-9+/=_-]{50,}", session):
        await reply(event, "❌ session string ঠিক না, পুরোটা কপি করে দিন" + note)
        return
    if not re.fullmatch(r"[a-z0-9_]{1,20}", name):
        await reply(event, "❌ নামে শুধু ইংরেজি ছোট অক্ষর, সংখ্যা আর _ চলবে" + note)
        return
    existing = find(name)
    if existing and not existing.dead:
        await reply(event, f"❌ {name} নামে আইডি আগে থেকেই আছে" + note)
        return
    same = next((a for a in accounts if a.session == session and not a.dead), None)
    if same:
        await reply(event, f"❌ এই session আগে থেকেই চালু আছে ({same.name})" + note)
        return
    if existing:
        await stop_account(name)
    new, error = await start_account(name, session, delay=random.uniform(3, 10))
    if new is None:
        await reply(event, f"❌ {error}" + note)
        return
    config["sessions"][name] = session
    await fb_set(config_root.child("sessions").child(name), session)
    if config["removed"].pop(name, None) is not None:
        await fb_delete(config_root.child("removed").child(name))
    await reply(event, f"✅ <b>{name}</b> যোগ হয়েছে ({html.escape(new.display)})\n"
                       f"প্রথম স্ক্যান শেষ হলে join শুরু করবে। /status দিয়ে দেখুন।" + note)


async def cmd_session_remove(acc, event, args):
    if not args:
        await reply(event, "ব্যবহার: /SessionRemove session2\n"
                           f"আইডি: {', '.join(a.name for a in accounts)}")
        return
    name = norm(args[0])
    target = find(name)
    in_config = name in config["sessions"]
    if not target and not in_config:
        await reply(event, f"❌ {html.escape(name)} নামে আইডি নেই")
        return
    others = [a for a in accounts if a is not target and not a.dead]
    if target and not target.dead and not others:
        await reply(event, "❌ শেষ চালু আইডিটা সরানো যাবে না")
        return
    if len(args) < 2 or args[1].lower() not in ("yes", "y", "confirm"):
        await reply(event, f"⚠️ {name} সরাতে নিশ্চিত করুন:\n/SessionRemove {name} yes")
        return
    extra = ""
    if in_config:
        config["sessions"].pop(name, None)
        await fb_delete(config_root.child("sessions").child(name))
    else:
        config["removed"][name] = True
        await fb_set(config_root.child("removed").child(name), True)
        extra = f"\nRender এর env এ {name.upper()} আছে, চাইলে ওখান থেকেও মুছে দিন।"
    await reply(event, f"🗑 {name} সরানো হয়েছে। এই আইডি যেসব চ্যানেলে ঢুকেছিল সেখান থেকে "
                       f"আর বের হবে না।" + extra)
    if target:
        await stop_account(name)


COMMANDS = {
    "command": cmd_help, "help": cmd_help, "status": cmd_status, "list": cmd_list,
    "pause": cmd_pause, "resume": cmd_resume,
    "sessionadd": cmd_session_add, "sessionremove": cmd_session_remove,
}


async def handle_command(acc, event):
    parts = (event.raw_text or "").split()
    if not parts:
        return
    handler = COMMANDS.get(parts[0][1:].split("@")[0].lower())
    if handler is None:
        await reply(event, "অজানা কমান্ড। সব কমান্ড দেখতে /command লিখুন।")
        return
    await handler(acc, event, parts[1:])


async def health(reader, writer):
    await reader.read(1024)
    writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
    await writer.drain()
    writer.close()


async def main():
    global shared_root, config_root
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    await asyncio.start_server(health, "0.0.0.0", int(os.environ.get("PORT", 10000)))

    # deploy এর সময় পুরনো instance বন্ধ হওয়ার জন্য অপেক্ষা (একই session দুই জায়গায় চলা যাবে না)
    try:
        await asyncio.wait_for(stop.wait(), int(os.environ.get("STARTUP_DELAY", 120)))
        return
    except asyncio.TimeoutError:
        pass

    firebase_admin.initialize_app(
        credentials.Certificate(json.loads(os.environ["FIREBASE_CREDENTIALS"])),
        {"databaseURL": os.environ["FIREBASE_DB_URL"]})
    shared_root = db.reference("giveaway_bot/shared/giveaways")
    config_root = db.reference("giveaway_bot/config")
    shared.update(await asyncio.to_thread(shared_root.get) or {})
    stored = await asyncio.to_thread(config_root.get) or {}
    config["sessions"] = dict(stored.get("sessions") or {})
    config["removed"] = dict(stored.get("removed") or {})

    settings["api_id"] = int(os.environ["API_ID"])
    settings["api_hash"] = os.environ["API_HASH"]
    settings["channels"] = [
        n.strip().rstrip("/").split("/")[-1].lstrip("@")
        for n in os.environ.get("MAIN_CHANNELS", DEFAULT_CHANNELS).split(",") if n.strip()]

    specs = build_specs()
    if not specs:
        raise SystemExit("SESSION1 (বা SESSION_STRING) পাওয়া যায়নি")
    bad = []
    for index, (name, session) in enumerate(specs):
        acc, error = await start_account(
            name, session, delay=index * random.uniform(20, 60), migrate=index == 0)
        if acc is None:
            bad.append(f"{name}: {error}")
    if not accounts:
        raise SystemExit("কোনো SESSION চালু নেই, make_session.py দিয়ে নতুন করে বানান")

    for line in bad:
        await post_notice(None, f"⚠️ চালু করা যায়নি: {html.escape(line)}")

    crashed = False
    while not stop.is_set() and not crashed:
        try:
            await asyncio.wait_for(stop.wait(), 5)
        except asyncio.TimeoutError:
            pass
        for task in list(tasks.values()):
            if task.done() and not task.cancelled() and task.exception():
                error = task.exception()
                crashed = True
                print("bot বন্ধ হওয়ার কারণ:")
                traceback.print_exception(type(error), error, error.__traceback__)
        if not any(not a.dead for a in accounts):
            crashed = True

    pending_tasks = list(tasks.values())
    for task in pending_tasks:
        task.cancel()
    await asyncio.gather(*pending_tasks, return_exceptions=True)
    for acc in list(accounts):
        await safe_disconnect(acc)
    if not stop.is_set():
        raise SystemExit(1)   # Render আবার চালু করবে


if __name__ == "__main__":
    asyncio.run(main())
